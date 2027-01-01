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
        XCTAssertEqual(try op.blockingRead("file"), data)
        XCTAssertEqual(try op.blockingRead("file", options: ReadOptions()), data)

        let range: OpenDAL.BytesRange = .bounded(offset: 1, length: 3)
        let middle = ReadOptions(range: range)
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

    func testFileModificationConditions() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let op: Operator
        do {
            op = try Operator(scheme: "fs", options: ["root": root.path])
        } catch let error as OperatorError where error.code == OPENDAL_UNSUPPORTED.rawValue {
            throw XCTSkip("Build with OPENDAL_FEATURES=opendal/services-fs to test conditional reads.")
        }
        var data = Data([1, 2, 3])
        try op.blockingWrite(&data, to: "file")
        let info = try op.blockingStat("file")
        let modified = try XCTUnwrap(info.lastModified)
        let before = modified.addingTimeInterval(-0.002)
        let after = modified.addingTimeInterval(0.002)
        let options = ReadOptions(ifModifiedSince: before, ifUnmodifiedSince: after)
        XCTAssertEqual(try op.blockingRead("file", options: options), data)
        for condition in [ReadOptions(ifModifiedSince: after), ReadOptions(ifUnmodifiedSince: before)] {
            XCTAssertThrowsError(try op.blockingRead("file", options: condition)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONDITION_NOT_MATCH.rawValue)
            }
        }

        let reader = try op.blockingReader(
            "file",
            options: .init(
                ifModifiedSince: before, ifUnmodifiedSince: after, contentLengthHint: info.contentLength, chunk: 1
            )
        )
        var byte: UInt8 = 0
        XCTAssertEqual(try withUnsafeMutableBytes(of: &byte) { try reader.read(into: $0) }, 1)
        XCTAssertEqual(byte, 1)
        for options in [ReaderOptions(ifModifiedSince: after), ReaderOptions(ifUnmodifiedSince: before)] {
            let stale = try op.blockingReader("file", options: options)
            XCTAssertThrowsError(try withUnsafeMutableBytes(of: &byte) { try stale.read(into: $0) }) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONDITION_NOT_MATCH.rawValue)
            }
        }
    }

    func testReaderOptionsControlLengthLookupAndSeeking() throws {
        let op = try Operator(scheme: "memory")
        let options = ReaderOptions(concurrent: 2, chunk: 2, prefetch: 1)
        XCTAssertThrowsError(try op.blockingReader("missing", options: options)) {
            XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_NOT_FOUND.rawValue)
        }
        let empty = try op.blockingReader("missing", options: .init(contentLengthHint: 0, chunk: 2))
        XCTAssertEqual(try empty.seek(0, from: .end), 0)

        var data = Data([1, 2, 3, 4, 5])
        try op.blockingWrite(&data, to: "file")
        let reader = try op.blockingReader("file", options: options)
        XCTAssertEqual(try reader.seek(-3, from: .end), 2)
        var result = [UInt8]()
        var buffer = [UInt8](repeating: 0, count: 2)
        while true {
            let count = try buffer.withUnsafeMutableBytes { try reader.read(into: $0) }
            if count == 0 { break }
            result.append(contentsOf: buffer.prefix(count))
        }
        XCTAssertEqual(result, [3, 4, 5])
    }

    func testReaderOptionErrors() throws {
        let op = try Operator(scheme: "memory")
        for options in [
            ReaderOptions(version: "v1"), ReaderOptions(ifMatch: "etag"), ReaderOptions(ifNoneMatch: "etag"),
            ReaderOptions(ifVersionMatch: "v1"), ReaderOptions(ifVersionNotMatch: "v1"),
        ] {
            XCTAssertThrowsError(try op.blockingReader("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
            }
        }
        let invalid = "value\0suffix"
        for options in [
            ReaderOptions(version: invalid), ReaderOptions(ifMatch: invalid), ReaderOptions(ifNoneMatch: invalid),
            ReaderOptions(ifVersionMatch: invalid), ReaderOptions(ifVersionNotMatch: invalid),
        ] {
            XCTAssertThrowsError(try op.blockingReader("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
        let invalidDate = Date(timeIntervalSince1970: .infinity)
        for options in [ReaderOptions(ifModifiedSince: invalidDate), ReaderOptions(ifUnmodifiedSince: invalidDate)] {
            XCTAssertThrowsError(try op.blockingReader("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
        }
    }

    func testReadOptionErrors() throws {
        let op = try Operator(scheme: "memory")
        for options in [
            ReadOptions(limit: 1, chunk: 1), ReadOptions(limit: 0, concurrent: 2),
        ] {
            XCTAssertThrowsError(try op.blockingRead("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
        }
        for seconds: TimeInterval in [.nan, .infinity, -.infinity, 1e16, -1e16, 1e12, -1e12] {
            let date = Date(timeIntervalSince1970: seconds)
            XCTAssertThrowsError(try op.blockingRead("file", options: .init(ifModifiedSince: date))) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
            XCTAssertThrowsError(
                try op.blockingPresignRead("file", expiresInSeconds: 60, options: .init(ifUnmodifiedSince: date))
            ) {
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
        }
        for options in [
            PresignReadOptions(version: invalid), PresignReadOptions(ifMatch: invalid), PresignReadOptions(ifNoneMatch: invalid),
            PresignReadOptions(ifVersionMatch: invalid), PresignReadOptions(ifVersionNotMatch: invalid),
            PresignReadOptions(overrideContentType: invalid), PresignReadOptions(overrideCacheControl: invalid),
            PresignReadOptions(overrideContentDisposition: invalid),
        ] {
            XCTAssertThrowsError(try op.blockingPresignRead("file", expiresInSeconds: 60, options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }
}
