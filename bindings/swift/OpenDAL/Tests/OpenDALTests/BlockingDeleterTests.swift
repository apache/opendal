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
    func testRecursiveDeleteKeepsSiblingPrefixes() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1, 2, 3])
        for path in ["logs/first", "logs/nested/child", "logs-old/first", "batch/child", "batch-old"] {
            try op.blockingWrite(&data, to: path)
        }

        let recursive = DeleteOptions(recursive: true)
        try op.blockingDelete("logs/", options: recursive)
        XCTAssertFalse(try op.blockingExists("logs/first"))
        XCTAssertFalse(try op.blockingExists("logs/nested/child"))
        XCTAssertEqual(try op.blockingRead("logs-old/first"), data)

        let deleter = try op.blockingDeleter(concurrent: 2)
        try deleter.delete("batch", options: recursive)
        try deleter.flush()
        XCTAssertFalse(try op.blockingExists("batch/child"))
        XCTAssertEqual(try op.blockingRead("batch-old"), data)
    }

    func testInvalidDeleteConditionsKeepFile() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingWrite(&data, to: "file")
        let deleter = try op.blockingDeleter()
        func check(_ options: DeleteOptions, _ code: opendal_code) throws {
            XCTAssertThrowsError(try op.blockingDelete("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, code.rawValue)
            }
            XCTAssertThrowsError(try deleter.delete("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, code.rawValue)
            }
            try deleter.flush()
            XCTAssertEqual(try op.blockingRead("file"), data)
        }

        for value in ["v1", "v1\0suffix"] {
            let code = value == "v1" ? OPENDAL_UNSUPPORTED : OPENDAL_UNEXPECTED
            try check(.init(version: value), code)
            try check(.init(ifMatch: value), code)
            try check(.init(ifNoneMatch: value), code)
            try check(.init(ifVersionMatch: value), code)
            try check(.init(ifVersionNotMatch: value), code)
        }

        try check(.init(ifNotChanged: op.blockingStat("file")), OPENDAL_CONFIG_INVALID)
        let weak = Metadata(consuming: try XCTUnwrap(opendal_metadata_new_for_condition(nil, "W/\"old\"")))
        try check(.init(ifNotChanged: weak), OPENDAL_CONFIG_INVALID)
        let versioned = Metadata(consuming: try XCTUnwrap(opendal_metadata_new_for_condition("v1", nil)))
        try check(.init(ifVersionMatch: "v2", ifNotChanged: versioned), OPENDAL_CONDITION_NOT_MATCH)
    }

    func testSerialOptionsReportErrorsOnDelete() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])
        try op.blockingWrite(&data, to: "directory/child")

        for deleter in try [
            op.blockingDeleter(), op.blockingDeleter(concurrent: 0), op.blockingDeleter(concurrent: 1),
        ] {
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

        let deleter = try op.blockingDeleter(concurrent: 2)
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
            deleter = try op.blockingDeleter(concurrent: 4)
        }
        XCTAssertNil(operatorReference)
        try deleter.delete("file")
        try deleter.flush()
    }
}
