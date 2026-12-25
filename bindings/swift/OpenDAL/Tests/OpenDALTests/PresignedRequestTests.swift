// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import COpenDAL
import Foundation
import XCTest

@testable import OpenDAL

final class PresignedRequestTests: XCTestCase {
    func testPresignErrors() throws {
        let op = try Operator(scheme: "memory")
        let signRead = op.blockingPresignRead
        let operations = [
            signRead, op.blockingPresignWrite,
            op.blockingPresignStat, op.blockingPresignDelete,
        ]
        for sign in operations {
            XCTAssertThrowsError(try sign("file", 60)) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
            }
            XCTAssertThrowsError(try sign("file\0suffix", 60)) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }

    func testRepeatedHeadersPreserveRawValues() {
        let headers = "x-test".withCString { name in
            [CChar(-1), 0].withUnsafeBufferPointer { bytes in
                let value = bytes.baseAddress!
                let fields = [
                    opendal_http_header_pair(key: name, value: value),
                    opendal_http_header_pair(key: name, value: value + 1),
                ]
                return fields.withUnsafeBufferPointer(PresignedRequest.copyHeaders)
            }
        }
        XCTAssertEqual(headers.map(\.name), ["x-test", "x-test"])
        XCTAssertEqual(headers.map(\.value), [Data([0xff]), Data()])
    }

    private func s3Operator() throws -> Operator {
        do {
            return try Operator(scheme: "s3", options: [
                "endpoint": "http://127.0.0.1:9000",
                "region": "us-east-1",
                "bucket": "test-bucket",
                "access_key_id": "test-key",
                "secret_access_key": "test-secret",
                "disable_config_load": "true",
                "disable_ec2_metadata": "true",
                "server_side_encryption": "AES256",
            ])
        } catch let error as OperatorError where error.code == OPENDAL_UNSUPPORTED.rawValue {
            throw XCTSkip("Build with OPENDAL_FEATURES=opendal/services-s3 to exercise signing.")
        }
    }

    func testS3PresignStatOptions() throws {
        let op = try s3Operator()
        let options = StatOptions(
            version: "v1", ifMatch: "\"tag\"", overrideContentType: "text/plain",
            overrideCacheControl: "private", overrideContentDisposition: "inline"
        )
        let request = try op.blockingPresignStat("file", expiresInSeconds: 123, options: options)
        XCTAssertEqual(request.method, "HEAD")
        let query = try XCTUnwrap(URLComponents(string: request.uri)?.queryItems)
        XCTAssertTrue(query.contains(URLQueryItem(name: "X-Amz-Expires", value: "123")))
        XCTAssertTrue(query.contains(URLQueryItem(name: "versionId", value: "v1")))
        XCTAssertTrue(query.contains(URLQueryItem(name: "response-content-type", value: "text/plain")))
        XCTAssertTrue(query.contains(URLQueryItem(name: "response-cache-control", value: "private")))
        XCTAssertTrue(query.contains(URLQueryItem(name: "response-content-disposition", value: "inline")))
        XCTAssertEqual(request.headers.first { $0.name == "if-match" }?.value, Data("\"tag\"".utf8))

        for (condition, name, value) in [
            (StatOptions(ifNoneMatch: "\"other\""), "if-none-match", "\"other\""),
            (StatOptions(ifModifiedSince: 0), "if-modified-since", "Thu, 01 Jan 1970 00:00:00 GMT"),
            (StatOptions(ifUnmodifiedSince: -1000), "if-unmodified-since", "Wed, 31 Dec 1969 23:59:59 GMT"),
        ] {
            let signed = try op.blockingPresignStat("file", expiresInSeconds: 60, options: condition)
            XCTAssertEqual(signed.headers.first { $0.name == name }?.value, Data(value.utf8))
        }
    }

    func testS3PresignAfterOperatorRelease() throws {
        func signRequests() throws -> [PresignedRequest] {
            let op = try s3Operator()
            let signStat = op.blockingPresignStat
            let options = ReadOptions(
                range: .suffix(8), ifMatch: "tag", ifModifiedSince: 1000,
                overrideContentType: "text/plain", overrideCacheControl: "private",
                overrideContentDisposition: "attachment"
            )
            let read = try op.blockingPresignRead("a file", expiresInSeconds: 123, options: options)
            XCTAssertEqual(read.headers.first { $0.name == "range" }?.value, Data("bytes=-8".utf8))
            XCTAssertEqual(read.headers.first { $0.name == "if-match" }?.value, Data("tag".utf8))
            XCTAssertEqual(
                read.headers.first { $0.name == "if-modified-since" }?.value,
                Data("Thu, 01 Jan 1970 00:00:01 GMT".utf8)
            )
            XCTAssertTrue(read.uri.removingPercentEncoding?.contains("response-content-type=text/plain") == true)
            XCTAssertTrue(read.uri.contains("response-cache-control=private"))
            XCTAssertTrue(read.uri.contains("response-content-disposition=attachment"))
            return try [
                op.blockingPresignRead("a file", expiresInSeconds: 123),
                op.blockingPresignWrite("a file", expiresInSeconds: 123),
                signStat("a file", 123),
                op.blockingPresignDelete("a file", expiresInSeconds: 123),
            ]
        }

        let requests = try signRequests()
        XCTAssertEqual(requests.map(\.method), ["GET", "PUT", "HEAD", "DELETE"])
        for request in requests {
            XCTAssertTrue(request.uri.contains("/test-bucket/a%20file?"))
            XCTAssertTrue(request.uri.contains("X-Amz-Expires=123"))
            XCTAssertTrue(request.uri.contains("X-Amz-Signature="))
            XCTAssertFalse(String(describing: request).contains("X-Amz-Signature="))
            XCTAssertFalse(String(reflecting: request).contains("X-Amz-Signature="))
        }
        let encryption = requests[1].headers.first { $0.name == "x-amz-server-side-encryption" }
        XCTAssertEqual(encryption?.value, Data("AES256".utf8))
    }
}
