//===----------------------------------------------------------------------===//
// Copyright © 2026 Apple Inc. and the container project authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//===----------------------------------------------------------------------===//

import ContainerImagesService
import Foundation
import Logging
import Testing

struct ContentStoreServiceTests {
    @Test func startingTakesWhatAnEarlierServiceLeftInIngest() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("content-store-\(UUID().uuidString)")
        defer { try? FileManager.default.removeItem(at: root) }

        // A session an earlier service opened and never completed, beside a
        // blob the store holds.
        let session = root.appendingPathComponent("content/ingest/\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: session, withIntermediateDirectories: true)
        try Data(repeating: 0xCD, count: 4096).write(to: session.appendingPathComponent("layer"))
        let blob = root.appendingPathComponent("content/blobs/sha256/held")
        try FileManager.default.createDirectory(at: blob.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("held".utf8).write(to: blob)

        _ = try ContentStoreService(root: root, log: Logger(label: "test"))

        #expect(!FileManager.default.fileExists(atPath: session.path))
        #expect(FileManager.default.fileExists(atPath: blob.path))
    }
}
