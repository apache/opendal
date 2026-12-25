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

final class ReadOptionsTests: XCTestCase {
    func testReadRangesAndLimits() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([0, 1, 2, 3, 4, 5])
        try op.blockingWrite(&data, to: "file")
        let read = op.blockingRead
        XCTAssertEqual(try read("file"), data)
        XCTAssertEqual(try op.blockingRead("file", options: ReadOptions()), data)

        let middle = ReadOptions(range: .bounded(offset: 1, length: 3))
        XCTAssertEqual(try op.blockingRead("file", options: middle), Data([1, 2, 3]))
        let tail = ReadOptions(range: .from(4), limit: 10)
        XCTAssertEqual(try op.blockingRead("file", options: tail), Data([4, 5]))
        let suffix = ReadOptions(range: .suffix(4), limit: 2)
        XCTAssertEqual(try op.blockingRead("file", options: suffix), Data([2, 3]))
        let chunked = ReadOptions(range: .suffix(10), contentLengthHint: 6, concurrent: 2, chunk: 2)
        XCTAssertEqual(try op.blockingRead("file", options: chunked), data)
        XCTAssertEqual(try op.blockingRead("missing", options: ReadOptions(limit: 0)), Data())
        XCTAssertEqual(try op.blockingRead("missing", options: ReadOptions(range: .suffix(0))), Data())
        XCTAssertThrowsError(try op.blockingRead("file", options: ReadOptions(range: .from(6), limit: 1))) {
            XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_RANGE_NOT_SATISFIED.rawValue)
        }
    }

    func testReadOptionErrors() throws {
        let op = try Operator(scheme: "memory")
        for options in [
            ReadOptions(limit: 1, chunk: 1), ReadOptions(limit: 0, concurrent: 2),
            ReadOptions(ifModifiedSince: .max), ReadOptions(ifUnmodifiedSince: .min),
        ] {
            XCTAssertThrowsError(try op.blockingRead("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
        }
        for limit: UInt64 in [0, 1] {
            let options = ReadOptions(limit: limit)
            XCTAssertThrowsError(try op.blockingPresignRead("file", expiresInSeconds: 60, options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
        }
        for options in [
            ReadOptions(version: "v1"), ReadOptions(ifVersionMatch: "v1"), ReadOptions(ifVersionNotMatch: "v1"),
        ] {
            XCTAssertThrowsError(try op.blockingRead("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
            }
        }
    }

    func testReadRejectsEmbeddedNuls() throws {
        let op = try Operator(scheme: "memory")
        let invalid = "value\0suffix"
        for options in [
            ReadOptions(version: invalid), ReadOptions(ifMatch: invalid), ReadOptions(ifNoneMatch: invalid),
            ReadOptions(ifVersionMatch: invalid), ReadOptions(ifVersionNotMatch: invalid),
            ReadOptions(overrideContentType: invalid), ReadOptions(overrideCacheControl: invalid),
            ReadOptions(overrideContentDisposition: invalid),
        ] {
            XCTAssertThrowsError(try op.blockingRead("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
            XCTAssertThrowsError(try op.blockingPresignRead("file", expiresInSeconds: 60, options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }
}
