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

import ContainerizationOCI
import CryptoKit
import Foundation
import Testing

@testable import ContainerBuild

// Tests for the commits the content-store stage answers, which seal a blob
// the builder streamed in and hand it to the store.
struct BuildRemoteContentCommitTests {
    @Test func testACommitWhoseBlobFailsToMoveLeavesNoIngestSession() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("content-\(UUID().uuidString)")
        defer { try? FileManager.default.removeItem(at: root) }
        // Given nowhere to gather, the build hands each blob to the store as
        // it arrives, through an ingest session of its own.
        let proxy = try BuildRemoteContentProxy(try LocalContentStore(path: root))
        let (replies, sender) = AsyncStream<ClientStream>.makeStream()

        let blob = Data("a blob the store never takes".utf8)
        let expected = "sha256:" + SHA256.hash(data: blob).map { String(format: "%02x", $0) }.joined()

        var chunk = ImageTransfer()
        chunk.metadata = ["action": "write", "ref": "layer", "offset": "0"]
        chunk.data = blob
        try await proxy.write(sender, chunk, "build")

        // The written blob goes away, so moving it into the session fails.
        let written = await proxy.writes.dir
        for file in try FileManager.default.contentsOfDirectory(at: written, includingPropertiesForKeys: nil) {
            try FileManager.default.removeItem(at: file)
        }

        var commit = ImageTransfer()
        commit.metadata = ["action": "commit", "ref": "layer", "expected": expected, "total": String(blob.count)]
        try await proxy.write(sender, commit, "build")
        sender.finish()

        var answers: [[String: String]] = []
        for await reply in replies {
            answers.append(reply.imageTransfer.metadata)
        }
        #expect(answers.count == 2)
        #expect(answers.last?["error"] != nil)
        let ingest = root.appendingPathComponent("ingest")
        #expect(try FileManager.default.contentsOfDirectory(atPath: ingest.path).isEmpty)

        await proxy.writes.discardAll()
    }
}
