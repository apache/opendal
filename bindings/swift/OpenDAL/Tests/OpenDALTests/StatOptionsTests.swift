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

final class StatOptionsTests: XCTestCase {
    func testStatDoesNotDropUnsupportedConditions() throws {
        let op = try Operator(scheme: "memory")
        var data = Data([1, 2, 3])
        try op.blockingWrite(&data, to: "file")
        let info = try op.blockingStat("file", options: .init(checksum: true))
        XCTAssertEqual(info.contentLength, 3)
        XCTAssertNil(info.checksum)

        let date = Date(timeIntervalSince1970: 1)
        for options in [
            StatOptions(ifModifiedSince: date), StatOptions(ifUnmodifiedSince: date),
            StatOptions(ifMatch: "tag"), StatOptions(ifNoneMatch: "tag"),
            StatOptions(ifVersionMatch: "v1"), StatOptions(ifVersionNotMatch: "v1"),
        ] {
            XCTAssertThrowsError(try op.blockingStat("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNSUPPORTED.rawValue)
            }
        }
    }

    func testInvalidConditions() throws {
        let op = try Operator(scheme: "memory")
        let invalid = "tag\0suffix"
        for options in [
            StatOptions(version: invalid), StatOptions(ifMatch: invalid), StatOptions(ifNoneMatch: invalid),
            StatOptions(ifVersionMatch: invalid), StatOptions(ifVersionNotMatch: invalid),
            StatOptions(overrideContentType: invalid), StatOptions(overrideCacheControl: invalid),
            StatOptions(overrideContentDisposition: invalid),
        ] {
            XCTAssertThrowsError(try op.blockingStat("file", options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
            XCTAssertThrowsError(try op.blockingPresignStat("file", expiresInSeconds: 60, options: options)) {
                XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_UNEXPECTED.rawValue)
            }
        }
        let invalidDate = Date(timeIntervalSince1970: .infinity)
        XCTAssertThrowsError(try op.blockingStat("file", options: .init(ifModifiedSince: invalidDate))) {
            XCTAssertEqual(($0 as? OperatorError)?.code, OPENDAL_CONFIG_INVALID.rawValue)
        }
    }
}
