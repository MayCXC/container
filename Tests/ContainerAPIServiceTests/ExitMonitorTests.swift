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

import ContainerRuntimeClient
import Containerization
import Testing

struct ExitMonitorTests {
    @Test func exitCallbackThatStopsItsOwnTrackingRunsUncancelled() async throws {
        let monitor = ExitMonitor()
        let (results, continuation) = AsyncStream<Bool>.makeStream()
        try await monitor.registerProcess(id: "work") { id, _ in
            await monitor.stopTracking(id: id)
            let slept: Bool
            do {
                try await Task.sleep(for: .milliseconds(1))
                slept = true
            } catch {
                slept = false
            }
            continuation.yield(slept && !Task.isCancelled)
            continuation.finish()
        }
        try await monitor.track(id: "work") { ExitStatus(exitCode: 0) }

        var iterator = results.makeAsyncIterator()
        #expect(await iterator.next() == true)
    }

    @Test func stopTrackingEndsAWaitInProgress() async throws {
        let monitor = ExitMonitor()
        let (results, continuation) = AsyncStream<Int32>.makeStream()
        try await monitor.registerProcess(id: "work") { _, status in
            continuation.yield(status.exitCode)
            continuation.finish()
        }
        try await monitor.track(id: "work") {
            try await Task.sleep(for: .seconds(3600))
            return ExitStatus(exitCode: 0)
        }
        await monitor.stopTracking(id: "work")

        var iterator = results.makeAsyncIterator()
        #expect(await iterator.next() == -1)
    }
}
