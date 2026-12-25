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

final class BlockingRenameTests: XCTestCase {
    func testRenameOptionsDefaultsAndMutation() {
        var options = RenameOptions()
        XCTAssertFalse(options.ifNotExists)

        options.ifNotExists = true
        XCTAssertTrue(options.ifNotExists)
    }

    func testRenameOptionsValidatesBeforeCheckingServiceSupport() throws {
        let op = try Operator(scheme: "memory")
        var contents = Data([1, 2, 3])
        try op.blockingWrite(&contents, to: "source")

        XCTAssertThrowsError(
            try op.blockingRename("source", to: "destination", options: RenameOptions())
        ) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
        }
        XCTAssertThrowsError(
            try op.blockingRename(
                "source",
                to: "destination",
                options: RenameOptions(ifNotExists: true)
            )
        ) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
        }
        XCTAssertEqual(try op.blockingRead("source"), contents)
    }

    func testRenameRejectsEmbeddedNulBeforeAllocatingOptions() throws {
        let op = try Operator(scheme: "memory")
        let options = RenameOptions(ifNotExists: true)

        for (source, destination) in [("a\0b", "c"), ("a", "b\0c")] {
            XCTAssertThrowsError(
                try op.blockingRename(source, to: destination, options: options)
            ) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }

    func testFileSystemRenameWithIfNotExists() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }

        let op: Operator
        do {
            op = try Operator(scheme: "fs", options: ["root": root.path])
        } catch let error as OperatorError where error.code == OPENDAL_UNSUPPORTED.rawValue {
            throw XCTSkip("Build with OPENDAL_FEATURES=opendal/services-fs to test file renames.")
        }
        guard op.capability().renameWithIfNotExists else {
            throw XCTSkip("The fs service does not advertise conditional renames on this platform.")
        }

        var contents = Data([1, 2, 3])
        try op.blockingWrite(&contents, to: "source")
        try op.blockingRename(
            "source",
            to: "destination",
            options: RenameOptions(ifNotExists: true)
        )
        XCTAssertEqual(try op.blockingRead("destination"), contents)
        XCTAssertFalse(try op.blockingExists("source"))

        var replacement = Data([4, 5, 6])
        try op.blockingWrite(&replacement, to: "source")
        XCTAssertThrowsError(
            try op.blockingRename(
                "source",
                to: "destination",
                options: RenameOptions(ifNotExists: true)
            )
        ) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_CONDITION_NOT_MATCH.rawValue)
        }
        XCTAssertEqual(try op.blockingRead("source"), replacement)
        XCTAssertEqual(try op.blockingRead("destination"), contents)
    }
}
