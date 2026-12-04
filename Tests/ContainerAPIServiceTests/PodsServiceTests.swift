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

import ContainerAPIService
import ContainerPersistence
import ContainerPlugin
import ContainerResource
import ContainerRuntimeClient
import ContainerTestSupport
import Containerization
import Foundation
import Logging
import SystemPackage
import Testing

struct PodsServiceTests {
    private let log = Logger(label: "test")

    @Test func deleteTakesThePodsRuntimeLogsAndNoOthers() async throws {
        try await TemporaryStorage.withTempDir { root in
            let appRoot = URL(fileURLWithPath: root.appending("app").string)
            let logRoot = root.appending("logs")
            try FileManager.default.createDirectory(atPath: logRoot.string, withIntermediateDirectories: true)

            // Two pods written down as a create writes them, one's name a
            // prefix of the other's.
            for id in ["web", "web2"] {
                try RuntimeConfiguration(
                    path: appRoot.appendingPathComponent("pods").appendingPathComponent(id),
                    initialFilesystem: .virtiofs(source: "/path/to/initfs", destination: "/", options: ["ro"]),
                    kernel: Kernel(path: URL(fileURLWithPath: "/path/to/kernel"), platform: .linuxArm),
                    podConfiguration: PodConfiguration(id: id)
                ).writeRuntimeConfiguration()
            }
            // The runtime's log for each pod, and one rotated out of the first.
            for name in [
                "container-runtime-linux-web.log",
                "container-runtime-linux-web.log.20261204-120000",
                "container-runtime-linux-web2.log",
            ] {
                #expect(FileManager.default.createFile(atPath: logRoot.appending(name).string, contents: Data("line\n".utf8)))
            }

            let pluginLoader = try PluginLoader(
                appRoot: appRoot,
                installRoot: appRoot,
                logRoot: logRoot,
                pluginDirectories: [],
                pluginFactories: []
            )
            let service = try PodsService(
                appRoot: appRoot,
                pluginLoader: pluginLoader,
                logRoot: logRoot,
                containerSystemConfig: ContainerSystemConfig(),
                log: log
            )
            try await service.delete(id: "web", force: false)

            #expect(try FileManager.default.contentsOfDirectory(atPath: logRoot.string) == ["container-runtime-linux-web2.log"])
            #expect(!FileManager.default.fileExists(atPath: appRoot.appendingPathComponent("pods/web").path))
            #expect(FileManager.default.fileExists(atPath: appRoot.appendingPathComponent("pods/web2").path))
        }
    }
}
