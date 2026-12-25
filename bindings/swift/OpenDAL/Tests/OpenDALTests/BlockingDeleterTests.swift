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
import XCTest

@testable import OpenDAL

final class BlockingDeleterTests: XCTestCase {
    func testDeleteOptionsAreScopedToEachPath() throws {
        let op = try Operator(scheme: "memory")
        let deleter = try op.blockingDeleter()
        let remove = op.blockingDelete
        let submit = deleter.delete
        var data = Data([1])
        for path in ["logs/old/file", "logs/older/file", "tmp/sub/file", "tmp2/file"] {
            try op.blockingWrite(&data, to: path)
        }

        let recursive = DeleteOptions(recursive: true)
        try op.blockingDelete("logs/old/", options: recursive)
        try deleter.delete("tmp/", options: recursive)
        try deleter.flush()
        XCTAssertFalse(try op.blockingExists("logs/old/file"))
        XCTAssertFalse(try op.blockingExists("tmp/sub/file"))

        XCTAssertThrowsError(try remove("logs/older/"))
        XCTAssertThrowsError(try submit("tmp2/"))
        XCTAssertThrowsError(try op.blockingDelete("logs/older/", options: DeleteOptions()))
        XCTAssertThrowsError(try deleter.delete("tmp2/", options: DeleteOptions()))
        XCTAssertEqual(try op.blockingRead("logs/older/file"), data)
        XCTAssertEqual(try op.blockingRead("tmp2/file"), data)
    }

    func testDeleteOptionsPreserveFileOnError() throws {
        let op = try Operator(scheme: "memory")
        let deleter = try op.blockingDeleter()
        var data = Data([1])
        try op.blockingWrite(&data, to: "file")
        let unchanged = DeleteOptions(ifNotChanged: try op.blockingStat("file"))

        for delete in [op.blockingDelete(_:options:), deleter.delete(_:options:)] {
            for options in [
                DeleteOptions(version: "v1"), DeleteOptions(ifMatch: "etag"),
                DeleteOptions(ifNoneMatch: "etag"), DeleteOptions(ifVersionMatch: "v1"),
                DeleteOptions(ifVersionNotMatch: "v1"),
            ] {
                XCTAssertThrowsError(try delete("file", options)) { error in
                    XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
                }
            }
            // Memory metadata has neither a version nor a strong ETag.
            XCTAssertThrowsError(try delete("file", unchanged)) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
            }
        }
        try deleter.flush()
        XCTAssertEqual(try op.blockingRead("file"), data)
    }

    func testDeleteOptionsRejectEmbeddedNul() throws {
        let op = try Operator(scheme: "memory")
        let deleter = try op.blockingDeleter()
        var data = Data([1])
        try op.blockingWrite(&data, to: "file")
        let invalid = "value\0suffix"
        for delete in [op.blockingDelete(_:options:), deleter.delete(_:options:)] {
            XCTAssertThrowsError(try delete("file\0suffix", DeleteOptions())) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
            for options in [
                DeleteOptions(version: invalid), DeleteOptions(ifMatch: invalid),
                DeleteOptions(ifNoneMatch: invalid), DeleteOptions(ifVersionMatch: invalid),
                DeleteOptions(ifVersionNotMatch: invalid),
            ] {
                XCTAssertThrowsError(try delete("file", options)) { error in
                    XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
                }
            }
        }
        try deleter.flush()
        XCTAssertEqual(try op.blockingRead("file"), data)
    }

    func testSerialOptionsReportErrorsOnDelete() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingWrite(&data, to: "directory/child")

        XCTAssertEqual(DeleterOptions().concurrent, 0)
        for options in [DeleterOptions(), DeleterOptions(concurrent: 1)] {
            let deleter = try op.blockingDeleter(options: options)
            XCTAssertThrowsError(try deleter.delete("directory/")) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }

    func testConcurrentDeleterReportsTaskFailureOnFlushAndRetries() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingCreateDirectory("directory/")
        try op.blockingWrite(&data, to: "directory/child")
        try op.blockingWrite(&data, to: "file")

        let deleter = try op.blockingDeleter(options: DeleterOptions(concurrent: 2))
        try deleter.delete("directory/")
        XCTAssertThrowsError(try deleter.flush()) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertEqual(try op.blockingRead("directory/child"), data)

        try op.blockingDelete("directory/child")
        XCTAssertTrue(try op.blockingExists("directory/"))
        try deleter.flush()
        XCTAssertFalse(try op.blockingExists("directory/"))
        try deleter.delete("file")
        try deleter.flush()
        XCTAssertFalse(try op.blockingExists("file"))
    }

    func testDeletesMultiplePathsAndReusesDeleterAfterFlush() throws {
        let op = try Operator(scheme: "memory")
        let paths = ["logs/first", "文档/café-🦀"]
        var data = Data([1, 2])
        for path in paths {
            try op.blockingWrite(&data, to: path)
        }
        try op.blockingWrite(&data, to: "later")

        let deleter = try op.blockingDeleter()
        for path in paths {
            try deleter.delete(path)
        }
        try deleter.delete("missing")
        try deleter.flush()
        for path in paths {
            XCTAssertFalse(try op.blockingExists(path))
        }
        XCTAssertEqual(try op.blockingRead("later"), data)

        try deleter.delete("later")
        try deleter.flush()
        try deleter.flush()
        XCTAssertFalse(try op.blockingExists("later"))
    }

    func testRejectsNulBeforeDeletingTruncatedPath() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingWrite(&data, to: "file")
        let deleter = try op.blockingDeleter()

        XCTAssertThrowsError(try deleter.delete("file\0suffix")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        try deleter.flush()
        XCTAssertEqual(try op.blockingRead("file"), data)
    }

    func testNonemptyDirectoryErrorPreservesChild() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingWrite(&data, to: "directory/child")
        let deleter = try op.blockingDeleter()

        XCTAssertThrowsError(try deleter.delete("directory/")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertEqual(try op.blockingRead("directory/child"), data)
    }

    func testDeleterOutlivesOperator() throws {
        weak var operatorReference: Operator?
        let deleter: BlockingDeleter
        do {
            let op = try Operator(scheme: "memory")
            operatorReference = op
            var data = Data([1])
            try op.blockingWrite(&data, to: "file")
            let open = op.blockingDeleter
            deleter = try open()
        }
        XCTAssertNil(operatorReference)
        try deleter.delete("file")
        try deleter.flush()
    }
}
