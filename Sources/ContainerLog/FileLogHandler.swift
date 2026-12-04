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

/// Log handler that appends messages to a file, which it rotates by size
/// and count.
///
/// A file that has reached its maximum size is moved aside before the next
/// message, under its name and the time it was moved, and a new file takes
/// its place. The oldest files moved aside are removed then, so the path
/// keeps no more than its maximum number of files, the one being written
/// included. The rotation follows the kubelet's for a container's log, and
/// the defaults are its `containerLogMaxSize` and `containerLogMaxFiles`
/// defaults.
/// https://kubernetes.io/docs/reference/config-api/kubelet-config.v1beta1/
/// https://github.com/kubernetes/kubernetes/blob/master/pkg/kubelet/logs/container_log_manager.go
public struct FileLogHandler: LogHandler {
    /// The size in bytes a log file reaches before it is rotated, the
    /// kubelet's `containerLogMaxSize` default of 10Mi.
    public static let defaultMaxSize: UInt64 = 10 * 1024 * 1024

    /// The number of files a log path keeps, the one being written included,
    /// the kubelet's `containerLogMaxFiles` default.
    public static let defaultMaxFiles = 5

    public var logLevel: Logger.Level = .info
    public var metadata: Logger.Metadata = [:]

    private let label: String
    private let category: String
    private let file: LogFile

    public subscript(metadataKey metadataKey: String) -> Logger.Metadata.Value? {
        get {
            self.metadata[metadataKey]
        }
        set {
            self.metadata[metadataKey] = newValue
        }
    }

    /// Create a log handler that appends to the specified file.
    ///
    /// The handlers in a process that write to the same path share one file,
    /// its size and its rotation, which the first of them to open the path
    /// sets.
    ///
    /// - Parameters:
    ///   - label: A unique identifier for the application.
    ///   - category: An identifier for the application subsystem.
    ///   - path: The log file location. The log handler creates the
    ///     file and parent directory if needed.
    ///   - maxSize: The size in bytes the file reaches before it is rotated.
    ///   - maxFiles: The number of files the path keeps, the one being
    ///     written included, at least two.
    /// - Returns: The log handler.
    public init(
        label: String,
        category: String,
        path: FilePath,
        maxSize: UInt64 = FileLogHandler.defaultMaxSize,
        maxFiles: Int = FileLogHandler.defaultMaxFiles
    ) throws {
        try self.init(label: label, category: category, path: path, maxSize: maxSize, maxFiles: maxFiles, now: { Date() })
    }

    /// Create a log handler whose rotations take the time from `now`.
    init(
        label: String,
        category: String,
        path: FilePath,
        maxSize: UInt64,
        maxFiles: Int,
        now: @escaping @Sendable () -> Date
    ) throws {
        // The file being written and the one just moved aside are the two
        // files the kubelet requires a container's log to keep.
        guard maxFiles > 1 else {
            throw FileLogFailure.invalidMaxFiles
        }
        self.label = label
        self.category = category
        self.file = try LogFile.shared(at: path, maxSize: maxSize, maxFiles: maxFiles, now: now)
    }

    public func log(event: LogEvent) {
        let timestampFormatter: ISO8601DateFormatter = {
            let formatter = ISO8601DateFormatter()
            formatter.formatOptions.insert(.withFractionalSeconds)
            return formatter
        }()
        let timestamp = timestampFormatter.string(from: Date())

        // Merge logger-level metadata with per-message metadata
        var effectiveMetadata = self.metadata
        if let metadata = event.metadata {
            effectiveMetadata.merge(metadata) { _, new in new }
        }

        let text: String
        if !effectiveMetadata.isEmpty {
            text = "\(timestamp) [\(event.level)] \(label) \(category) \(effectiveMetadata.description): \(event.message)\n"
        } else {
            text = "\(timestamp) [\(event.level)] \(label): \(category) \(event.message)\n"
        }
        if let data = text.data(using: .utf8) {
            file.write(data)
        }
    }

    /// Failures relating to the log handler.
    public enum FileLogFailure: Error {
        /// The log handler could not open the log file.
        case openFailed
        /// The log handler was asked to keep fewer than two files.
        case invalidMaxFiles
    }
}

/// A log file and the files rotated out of it, shared by every handler in the
/// process that writes to its path, so their messages count toward one size
/// and one rotation moves the file for all of them.
private final class LogFile: Sendable {
    private static let opened = Mutex<[FilePath: LogFile]>([:])

    private struct Output {
        var handle: FileHandle
        var size: UInt64
    }

    private let path: FilePath
    private let maxSize: UInt64
    private let maxFiles: Int
    private let now: @Sendable () -> Date
    private let output: Mutex<Output>

    /// The log file at `path`, which the first handler to ask for it opens.
    static func shared(at path: FilePath, maxSize: UInt64, maxFiles: Int, now: @escaping @Sendable () -> Date) throws -> LogFile {
        try Self.opened.withLock { opened in
            if let file = opened[path] {
                return file
            }
            let file = try LogFile(path: path, maxSize: maxSize, maxFiles: maxFiles, now: now)
            opened[path] = file
            return file
        }
    }

    private init(path: FilePath, maxSize: UInt64, maxFiles: Int, now: @escaping @Sendable () -> Date) throws {
        let parentPath = path.removingLastComponent()
        try FileManager.default.createDirectory(atPath: parentPath.string, withIntermediateDirectories: true)
        self.path = path
        self.maxSize = maxSize
        self.maxFiles = maxFiles
        self.now = now
        self.output = Mutex(try Self.openAtEnd(path))
    }

    /// Open the file at `path` for writing at its end, creating it if needed.
    private static func openAtEnd(_ path: FilePath) throws -> Output {
        if !FileManager.default.fileExists(atPath: path.string) {
            FileManager.default.createFile(atPath: path.string, contents: nil)
        }
        guard let handle = FileHandle(forWritingAtPath: path.string) else {
            throw FileLogHandler.FileLogFailure.openFailed
        }
        return Output(handle: handle, size: try handle.seekToEnd())
    }

    /// Append a message, rotating the file first once it has reached its
    /// maximum size.
    func write(_ data: Data) {
        self.output.withLock { output in
            if output.size >= self.maxSize {
                self.rotate(&output)
            }
            // A message the file cannot take has nowhere else to go.
            guard (try? output.handle.write(contentsOf: data)) != nil else {
                return
            }
            output.size += UInt64(data.count)
        }
    }

    /// Move the file aside under its name and the time, remove the oldest of
    /// the files moved aside beyond what the path keeps, and start a new file,
    /// as the kubelet's log manager rotates a container's log.
    ///
    /// The names carry the time to the second, in UTC, so they sort in the
    /// order the files were moved aside, which is the order the oldest go in.
    /// A file is moved aside at most once a second, as the kubelet rotates a
    /// log at most once a monitoring period, and until the next second it
    /// takes the messages that come.
    private func rotate(_ output: inout Output) {
        guard let name = self.path.lastComponent?.string else {
            return
        }
        let directory = self.path.removingLastComponent()
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.timeZone = .gmt
        formatter.dateFormat = "yyyyMMdd-HHmmss"
        let rotated = directory.appending("\(name).\(formatter.string(from: self.now()))")
        guard !FileManager.default.fileExists(atPath: rotated.string) else {
            return
        }

        // The file being written and the one about to be moved aside count
        // toward the files the path keeps, so the newest maxFiles - 2 of those
        // already moved aside stay.
        let movedAside = ((try? FileManager.default.contentsOfDirectory(atPath: directory.string)) ?? [])
            .filter { $0.hasPrefix("\(name).") }
            .sorted()
        for excess in movedAside.dropLast(self.maxFiles - 2) {
            try? FileManager.default.removeItem(atPath: directory.appending(excess).string)
        }

        // A file someone else has moved or removed leaves nothing to move
        // aside, and the new file takes its place all the same.
        let present = FileManager.default.fileExists(atPath: self.path.string)
        if present {
            guard (try? FileManager.default.moveItem(atPath: self.path.string, toPath: rotated.string)) != nil else {
                return
            }
        }
        guard let next = try? Self.openAtEnd(self.path) else {
            // The file goes back to be rotated with a later message, as the
            // kubelet renames a rotated log back when the runtime cannot
            // reopen it.
            if present {
                try? FileManager.default.moveItem(atPath: rotated.string, toPath: self.path.string)
            }
            return
        }
        try? output.handle.close()
        output = next
    }
}
