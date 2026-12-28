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

final class BlockingWriteTests: XCTestCase {
    func testReturnsFileMetadataAndWritesBytes() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([0, 1, 2, 255])

        let metadata = try op.blockingWriteWithMetadata(&data, to: "file")

        XCTAssertTrue(metadata.isFile)
        XCTAssertFalse(metadata.isDirectory)
        XCTAssertEqual(metadata.contentLength, 4)
        XCTAssertEqual(try op.blockingRead("file"), Data([0, 1, 2, 255]))
    }

    func testReturnsZeroLengthForEmptyData() throws {
        let op = try Operator(scheme: "memory")
        var data = Data()

        let metadata = try op.blockingWriteWithMetadata(&data, to: "empty")

        XCTAssertTrue(metadata.isFile)
        XCTAssertEqual(metadata.contentLength, 0)
        XCTAssertEqual(try op.blockingRead("empty"), Data())
    }

    func testRejectsNulBeforeWritingTruncatedPath() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])

        XCTAssertThrowsError(try op.blockingWriteWithMetadata(&data, to: "file\0suffix")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertFalse(try op.blockingExists("file"))
    }

    func testPropagatesDirectoryError() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1])

        XCTAssertThrowsError(try op.blockingWriteWithMetadata(&data, to: "directory/")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_IS_A_DIRECTORY.rawValue)
        }
    }

    func testMetadataOutlivesOperator() throws {
        weak var operatorReference: Operator?
        let metadata: Metadata
        do {
            let op = try Operator(scheme: "memory")
            operatorReference = op
            var data = Data([1, 2])
            metadata = try op.blockingWriteWithMetadata(&data, to: "file")
        }

        XCTAssertNil(operatorReference)
        XCTAssertTrue(metadata.isFile)
        XCTAssertEqual(metadata.contentLength, 2)
    }
}
