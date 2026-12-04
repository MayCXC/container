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

import Foundation
import Logging
import Synchronization
import SystemPackage
import Testing

@testable import ContainerLog

struct FileLogHandlerTests {
    /// A clock the test moves by hand, starting at 2027-01-15 08:00:00 UTC.
    private final class Clock: Sendable {
        private let time = Mutex(Date(timeIntervalSince1970: 1_800_000_000))

        var now: Date {
            self.time.withLock { $0 }
        }

        func advance() {
            self.time.withLock { $0 += 1 }
        }
    }

    @Test func rotatesAFullFileAndKeepsItsMaximumNumberOfFiles() throws {
        let directory = FilePath(FileManager.default.temporaryDirectory.appendingPathComponent("file-log-\(UUID().uuidString)").path)
        defer { try? FileManager.default.removeItem(atPath: directory.string) }
        let path = directory.appending("helper.log")
        let clock = Clock()
        let handler = try FileLogHandler(label: "test", category: "rotation", path: path, maxSize: 16, maxFiles: 3, now: { clock.now })
        let log = Logger(label: "test") { _ in handler }

        // Every message is longer than the maximum size, so each one after the
        // first finds the file full, a second after the one before it.
        for message in 0..<6 {
            clock.advance()
            log.info("message \(message)")
        }

        let files = try FileManager.default.contentsOfDirectory(atPath: directory.string).sorted()
        #expect(files == ["helper.log", "helper.log.20270115-080005", "helper.log.20270115-080006"])
        #expect(try String(contentsOfFile: path.string, encoding: .utf8).hasSuffix("message 5\n"))
        #expect(try String(contentsOfFile: path.string + ".20270115-080006", encoding: .utf8).hasSuffix("message 4\n"))
        #expect(try String(contentsOfFile: path.string + ".20270115-080005", encoding: .utf8).hasSuffix("message 3\n"))
    }

    @Test func movesAFileAsideAtMostOnceASecond() throws {
        let directory = FilePath(FileManager.default.temporaryDirectory.appendingPathComponent("file-log-\(UUID().uuidString)").path)
        defer { try? FileManager.default.removeItem(atPath: directory.string) }
        let path = directory.appending("helper.log")
        let clock = Clock()
        let handler = try FileLogHandler(label: "test", category: "rotation", path: path, maxSize: 16, maxFiles: 3, now: { clock.now })
        let log = Logger(label: "test") { _ in handler }

        // Within one second the first full file is moved aside, and the file
        // that takes its place takes the rest of that second's messages.
        for message in 0..<3 {
            log.info("message \(message)")
        }

        let files = try FileManager.default.contentsOfDirectory(atPath: directory.string).sorted()
        #expect(files == ["helper.log", "helper.log.20270115-080000"])
        let current = try String(contentsOfFile: path.string, encoding: .utf8)
        #expect(current.contains("message 1\n"))
        #expect(current.hasSuffix("message 2\n"))
        #expect(try String(contentsOfFile: path.string + ".20270115-080000", encoding: .utf8).hasSuffix("message 0\n"))
    }

    @Test func handlersWritingOnePathShareItsRotation() throws {
        let directory = FilePath(FileManager.default.temporaryDirectory.appendingPathComponent("file-log-\(UUID().uuidString)").path)
        defer { try? FileManager.default.removeItem(atPath: directory.string) }
        let path = directory.appending("helper.log")
        let clock = Clock()
        let first = try FileLogHandler(label: "first", category: "rotation", path: path, maxSize: 16, maxFiles: 3, now: { clock.now })
        let second = try FileLogHandler(label: "second", category: "rotation", path: path, maxSize: 16, maxFiles: 3, now: { clock.now })

        Logger(label: "first") { _ in first }.info("before")
        clock.advance()
        Logger(label: "first") { _ in first }.info("rotates")
        Logger(label: "second") { _ in second }.info("after")

        let current = try String(contentsOfFile: path.string, encoding: .utf8)
        #expect(current.contains("first: rotation rotates\n"))
        #expect(current.contains("second: rotation after\n"))
        let movedAside = try String(contentsOfFile: path.string + ".20270115-080001", encoding: .utf8)
        #expect(movedAside.contains("first: rotation before\n"))
        #expect(!movedAside.contains("after"))
    }

    @Test func refusesToKeepFewerThanTwoFiles() throws {
        let directory = FilePath(FileManager.default.temporaryDirectory.appendingPathComponent("file-log-\(UUID().uuidString)").path)
        defer { try? FileManager.default.removeItem(atPath: directory.string) }
        #expect(throws: FileLogHandler.FileLogFailure.invalidMaxFiles) {
            _ = try FileLogHandler(label: "test", category: "rotation", path: directory.appending("helper.log"), maxFiles: 1)
        }
    }
}
