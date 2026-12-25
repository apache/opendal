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

final class BlockingCopierTests: XCTestCase {
    func testOpenErrors() throws {
        let op = try Operator(scheme: "memory")

        XCTAssertThrowsError(try op.blockingCopier("source", to: "destination")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
        }
        XCTAssertThrowsError(try op.blockingCopier("source", to: "/./source")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_IS_SAME_FILE.rawValue)
        }
        XCTAssertThrowsError(try op.blockingCopier("source/", to: "destination")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_IS_A_DIRECTORY.rawValue)
        }
        for (source, destination) in [("a\0b", "c"), ("a", "b\0c")] {
            XCTAssertThrowsError(try op.blockingCopier(source, to: destination)) { error in
                XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
    }

    func testFileSystemCopyAndAbort() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }

        let op: Operator
        do {
            op = try Operator(scheme: "fs", options: ["root": root.path])
        } catch let error as OperatorError where error.code == OPENDAL_UNSUPPORTED.rawValue {
            throw XCTSkip("Build with OPENDAL_FEATURES=opendal/services-fs to test file copies.")
        }

        var data = Data([0, 1, 255])
        try op.blockingWrite(&data, to: "source")
        let copier = try op.blockingCopier("source", to: "destination")
        XCTAssertFalse(try op.blockingExists("destination"))
        XCTAssertNil(try copier.next())
        XCTAssertNil(try copier.next())
        try copier.abort()
        XCTAssertEqual(try op.blockingRead("destination"), data)

        let pending = try op.blockingCopier("source", to: "cancelled")
        try pending.abort()
        XCTAssertNil(try pending.next())
        XCTAssertFalse(try op.blockingExists("cancelled"))

        let missing = try op.blockingCopier("missing", to: "destination")
        XCTAssertThrowsError(try missing.next()) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_NOT_FOUND.rawValue)
        }
        XCTAssertNil(try missing.next())
        try missing.abort()
        XCTAssertNil(try missing.next())
    }
}
