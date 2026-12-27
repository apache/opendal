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

final class BlockingRestoreTests: XCTestCase {
    func testRestoreValidatesOptionsBeforeCheckingSupport() throws {
        let op = try Operator(scheme: "memory")
        let path = "report.csv"
        var contents = Data("recreated".utf8)
        try op.blockingWrite(&contents, to: path)

        XCTAssertThrowsError(try op.blockingRestore(path)) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
        }
        XCTAssertThrowsError(try op.blockingRestore(path, ifNotExists: true)) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
        }
        XCTAssertThrowsError(
            try op.blockingRestore(path, version: "v1", ifNotExists: true)
        ) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
        }
        XCTAssertEqual(try op.blockingRead(path), contents)
    }

    func testRestoreRejectsDirectory() throws {
        let op = try Operator(scheme: "memory")

        XCTAssertThrowsError(try op.blockingRestore("logs/")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_IS_A_DIRECTORY.rawValue)
        }
    }

    func testRestoreRejectsEmbeddedNul() throws {
        let op = try Operator(scheme: "memory")

        XCTAssertThrowsError(try op.blockingRestore("report.csv\0suffix")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertThrowsError(try op.blockingRestore("report.csv", version: "v1\0suffix")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
    }
}
