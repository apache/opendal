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

final class BlockingWriterTests: XCTestCase {
    func testWritesChunksInOrderAndReturnsMetadata() throws {
        let op = try Operator(scheme: "memory")
        let writer = try op.blockingWriter("file")
        var chunk = Data([0, 1])
        XCTAssertEqual(try writer.write(chunk), 2)
        XCTAssertEqual(try writer.write(Data()), 0)
        chunk[0] = 255
        XCTAssertEqual(try writer.write(chunk), 2)

        let metadata = try writer.close()
        XCTAssertTrue(metadata.isFile)
        XCTAssertEqual(metadata.contentLength, 4)
        XCTAssertEqual(try op.blockingRead("file"), Data([0, 1, 255, 1]))
        assertFinished(writer)
    }

    func testClosesEmptyFileAfterOperatorRelease() throws {
        weak var operatorReference: Operator?
        let writer: BlockingWriter
        do {
            let op = try Operator(scheme: "memory")
            operatorReference = op
            writer = try op.blockingWriter("empty")
        }
        XCTAssertNil(operatorReference)
        XCTAssertEqual(try writer.write(Data()), 0)
        XCTAssertEqual(try writer.close().contentLength, 0)
    }

    func testAbortDiscardsBufferedWrite() throws {
        let op = try Operator(scheme: "memory")
        let writer = try op.blockingWriter("file")
        try writer.write(Data([1]))
        try writer.abort()
        assertFinished(writer)
        XCTAssertFalse(try op.blockingExists("file"))
    }

    func testReleasingUnfinishedWriterDoesNotCommit() throws {
        let op = try Operator(scheme: "memory")
        do {
            let writer = try op.blockingWriter("file")
            try writer.write(Data([1]))
        }
        XCTAssertFalse(try op.blockingExists("file"))
    }

    func testRejectsInvalidPaths() throws {
        let op = try Operator(scheme: "memory")
        XCTAssertThrowsError(try op.blockingWriter("directory/")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_IS_A_DIRECTORY.rawValue)
        }
        XCTAssertThrowsError(try op.blockingWriter("file\0suffix")) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
    }

    private func assertFinished(_ writer: BlockingWriter) {
        XCTAssertThrowsError(try writer.write(Data())) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertThrowsError(try writer.close()) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
        XCTAssertThrowsError(try writer.abort()) { error in
            XCTAssertEqual((error as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
        }
    }
}
