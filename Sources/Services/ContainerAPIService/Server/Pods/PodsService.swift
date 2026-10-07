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

import ContainerAPIClient
import ContainerPersistence
import ContainerPlugin
import ContainerResource
import ContainerRuntimeClient
import Containerization
import ContainerizationError
import ContainerizationExtras
import ContainerizationOCI
import Foundation
import Logging
import SystemPackage

/// Manages pods: machines that several containers run inside and share.
///
/// The verbs follow the runtime interface's sandbox lifecycle, which every
/// runtime serving Kubernetes implements, so what a pod does here is what a pod
/// does elsewhere.
/// https://github.com/kubernetes/cri-api/blob/master/pkg/apis/runtime/v1/api.proto
public actor PodsService {
    struct PodState {
        var configuration: PodConfiguration
        var state: PodState.Lifecycle = .notReady
        var client: RuntimeClient? = nil
        var startedDate: Date? = nil

        enum Lifecycle {
            case notReady
            case ready
        }

        func getClient() throws -> RuntimeClient {
            guard let client else {
                throw ContainerizationError(
                    .invalidState,
                    message: "pod \(configuration.id) is not running"
                )
            }
            return client
        }
    }

    /// The runtime plugin a pod's machine is driven by.
    static let runtimeHandler = "container-runtime-linux"

    private static let machServicePrefix = "com.apple.container"

    /// The launchd domain, asked for once while the service is being built.
    ///
    /// Answering it runs `launchctl` and waits for it, which is a thread
    /// blocked until that process is done. Held in a stored property it is a
    /// wait the service makes as it is constructed; held in a static it would
    /// be made the first time a label is wanted, and the first time is inside
    /// a task, on a thread the concurrency pool needs back. That wait never
    /// ends, and because a static is initialized once every later caller waits
    /// on the same unfinished initialization, with nothing thrown and nothing
    /// logged to say so.
    private let launchdDomainString: String

    private static func fullLaunchdServiceLabel(domain: String, runtimeName: String, instanceId: String) -> String {
        "\(domain)/\(Self.machServicePrefix).\(runtimeName).\(instanceId)"
    }

    private let log: Logger
    private let debugHelpers: Bool
    private let podRoot: URL
    private let pluginLoader: PluginLoader
    private let runtimePlugins: [Plugin]
    private let containerSystemConfig: ContainerSystemConfig

    /// The directory the helpers this service registers write their logs in,
    /// which its plugin loader hands them, or `nil` when they log to the
    /// system's log facility.
    private let logRoot: FilePath?

    private let lock: AsyncLock
    private var pods: [String: PodState]

    // The containers a pod holds are the containers service's to know, so it
    // is asked rather than tracked twice.
    private weak var containersService: ContainersService?
    private weak var networksService: NetworksService?

    public init(
        appRoot: URL,
        pluginLoader: PluginLoader,
        logRoot: FilePath?,
        containerSystemConfig: ContainerSystemConfig,
        debugHelpers: Bool = false,
        log: Logger
    ) throws {
        self.log = log
        self.debugHelpers = debugHelpers
        self.podRoot = appRoot.appendingPathComponent("pods")
        self.pluginLoader = pluginLoader
        self.runtimePlugins = pluginLoader.findPlugins().filter { $0.hasType(.runtime) }
        self.containerSystemConfig = containerSystemConfig
        self.logRoot = logRoot
        self.lock = AsyncLock()
        self.launchdDomainString = try ServiceManager.getDomainString()
        self.pods = try Self.loadAtBoot(root: self.podRoot, log: log)
    }

    public func setContainersService(_ service: ContainersService) async {
        self.containersService = service
    }

    public func setNetworksService(_ service: NetworksService) async {
        self.networksService = service
    }

    /// The pods on disk, which outlive the process that made them.
    ///
    /// A pod's bundle is materialized by its machine's first boot, so a pod
    /// created and not yet booted has only the runtime configuration its
    /// create wrote; the pod's own configuration is read from whichever of
    /// the two holds it.
    static func loadAtBoot(root: URL, log: Logger) throws -> [String: PodState] {
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        var pods: [String: PodState] = [:]
        let entries = try FileManager.default.contentsOfDirectory(at: root, includingPropertiesForKeys: nil)
        for entry in entries {
            do {
                let bundle = ContainerResource.Bundle(path: entry)
                let configuration: PodConfiguration
                if bundle.isPod {
                    configuration = try bundle.podConfiguration
                } else if let embedded = try RuntimeConfiguration.readRuntimeConfiguration(from: entry).podConfiguration {
                    configuration = embedded
                } else {
                    log.warning("skipping a bundle that is not a pod's", metadata: ["path": "\(entry.path)"])
                    continue
                }
                pods[configuration.id] = PodState(configuration: configuration)
            } catch {
                log.warning("skipping unreadable pod", metadata: ["path": "\(entry.path)", "error": "\(error)"])
            }
        }
        return pods
    }

    /// Adopt the machines that outlived the process that made them.
    ///
    /// A pod's machine is a launchd service, so it survives the control
    /// plane that registered it. A restarted control plane would otherwise
    /// hold every pod as not ready and answer stops and deletes against
    /// machines it cannot reach; the kubelet reconciles the same gap by
    /// listing what its runtime actually holds when it starts, and
    /// containerd by re-dialing the shims it finds alive.
    /// https://github.com/kubernetes/cri-api/blob/master/pkg/apis/runtime/v1/api.proto
    ///
    /// Each pod whose service still answers is dialed and believed: the
    /// machine's own snapshot says whether it runs. A pod whose service is
    /// gone stays written down and not ready, which is what it was before
    /// its machine first booted.
    public func reconnect() async {
        await self.lock.withLock(logMetadata: ["acquirer": "\(#function)"]) { context in
            let pods = await self.pods
            self.log.info("looking for machines to adopt", metadata: ["pods": "\(pods.count)"])
            for (id, var state) in pods {
                guard state.client == nil else {
                    continue
                }
                let runtime = state.configuration.runtimeHandler
                // launchctl answers for the service's bare label: not the
                // domain-prefixed form bootout takes, and not the mach name
                // the client dials, which carries the runtime prefix.
                let label = "\(Self.machServicePrefix).\(runtime).\(id)"
                guard (try? ServiceManager.isRegistered(fullServiceLabel: label)) == true else {
                    self.log.info("no service answers for the pod", metadata: ["pod": "\(id)"])
                    continue
                }
                do {
                    let client = try await RuntimeClient.create(id: id, runtime: runtime)
                    let sandbox = try await client.state()
                    guard sandbox.status == .ready else {
                        self.log.info(
                            "a pod's machine answered but is not ready",
                            metadata: ["pod": "\(id)", "status": "\(sandbox.status)"])
                        continue
                    }
                    state.client = client
                    state.state = .ready
                    state.startedDate = sandbox.containers.compactMap { $0.startedDate }.min()
                    await self.setPodState(id, state, context: context)
                    self.log.info("adopted a running machine", metadata: ["pod": "\(id)"])
                } catch {
                    self.log.warning(
                        "a pod's service answered launchd but not the runtime",
                        metadata: ["pod": "\(id)", "error": "\(error)"])
                }
            }
        }
    }

    /// Where a pod keeps what it is made of.
    public func path(for id: String) -> URL {
        self.podRoot.appendingPathComponent(id)
    }

    /// The boot log of the machine a pod runs.
    ///
    /// The machine is the pod's rather than any one container's: every
    /// container the pod holds boots on it, and one log records that boot, so
    /// the pod is what answers for it.
    public func bootLog(for id: String) throws -> FileHandle {
        let bundle = ContainerResource.Bundle(path: self.path(for: id))
        return try FileHandle(forReadingFrom: bundle.bootlog)
    }

    /// The client for the machine a pod runs, which its containers are
    /// reached through.
    public func client(for id: String) throws -> RuntimeClient {
        try self._getPodState(id: id).getClient()
    }

    /// The initial filesystem a pod's machine boots, which holds the agent,
    /// and the image it was taken from.
    private func getInitBlock(for platform: Platform, imageRef: String? = nil) async throws -> (Filesystem, ImageDescription) {
        let ref = imageRef ?? containerSystemConfig.vminit.image
        let initImage = try await ClientImage.fetch(reference: ref, platform: platform, containerSystemConfig: containerSystemConfig)
        var fs = try await initImage.getCreateSnapshot(platform: platform)
        fs.options = ["ro"]
        return (fs, initImage.description)
    }

    /// Bring a pod's init filesystem to the image the plane boots, when the
    /// pod records a different one or none.
    ///
    /// The bundle keeps a copy of the init filesystem, taken when the pod was
    /// made, and every machine the pod boots runs that copy; a plane given a
    /// new init image since then would boot the pod on the agent it was made
    /// with. So before a fresh machine boots, the plane's init image is
    /// resolved again and, when its digest is not the one the pod records,
    /// the runtime configuration, the bundle's copy and the record are brought
    /// to it. Only a boot reads the copy, so a running machine is untouched,
    /// and a pod that records no image is brought to the current one.
    private func refreshInitImage(of configuration: PodConfiguration, at path: URL) async throws -> PodConfiguration {
        let runtimeConfig = try RuntimeConfiguration.readRuntimeConfiguration(from: path)
        let (initialFilesystem, description) = try await self.getInitBlock(for: runtimeConfig.kernel.platform.ociPlatform())
        guard description.digest != configuration.initImage?.digest else {
            return configuration
        }
        var configuration = configuration
        configuration.initImage = description
        try RuntimeConfiguration(
            path: runtimeConfig.path,
            initialFilesystem: initialFilesystem,
            kernel: runtimeConfig.kernel,
            containerConfiguration: runtimeConfig.containerConfiguration,
            podConfiguration: configuration,
            containerRootFilesystem: runtimeConfig.containerRootFilesystem,
            options: runtimeConfig.options,
            runtimeData: runtimeConfig.runtimeData
        ).writeRuntimeConfiguration()
        let bundle = ContainerResource.Bundle(path: path)
        if bundle.isPod {
            try bundle.setInitialFilesystem(cloning: initialFilesystem)
            try bundle.set(podConfiguration: configuration)
        }
        log.info(
            "pod init image refreshed",
            metadata: ["id": "\(configuration.id)", "image": "\(description.reference)", "digest": "\(description.digest)"]
        )
        return configuration
    }

    /// Write down a pod that boots the init image named, or the default one.
    public func create(configuration: PodConfiguration, kernel: Kernel, initImage: String? = nil) async throws {
        let (initialFilesystem, description) = try await self.getInitBlock(for: kernel.platform.ociPlatform(), imageRef: initImage)
        var configuration = configuration
        configuration.initImage = description
        try await self.create(
            configuration: configuration,
            kernel: kernel,
            initialFilesystem: initialFilesystem
        )
    }

    /// Write down a pod, so containers can be placed in it before it boots.
    ///
    /// A caller holding the init filesystem already, such as one making the pod
    /// for a container whose own init image was resolved when it was created,
    /// passes it here rather than naming an image to resolve again.
    public func create(configuration: PodConfiguration, kernel: Kernel, initialFilesystem: Filesystem) async throws {
        log.debug(
            "PodsService: enter",
            metadata: [
                "func": "\(#function)",
                "id": "\(configuration.id)",
            ]
        )
        defer {
            log.debug(
                "PodsService: exit",
                metadata: [
                    "func": "\(#function)",
                    "id": "\(configuration.id)",
                ]
            )
        }

        try await self.lock.withLock(logMetadata: ["acquirer": "\(#function)", "id": "\(configuration.id)"]) { context in
            guard await self.pods[configuration.id] == nil else {
                throw ContainerizationError(.exists, message: "pod already exists: \(configuration.id)")
            }

            // A name on a network answers for one thing on it. The names live
            // on the attachments a pod holds, since the pod holds the network
            // its containers share, so it is here that two of them are kept
            // from answering to the same one, which is what a container with a
            // machine of its own was held to when it held its own attachments.
            var taken = Set<String>()
            for pod in await self.pods.values {
                for attachment in pod.configuration.networks {
                    taken.insert(attachment.options.hostname)
                }
            }
            let clashing = configuration.networks.map { $0.options.hostname }.filter { taken.contains($0) }
            guard clashing.isEmpty else {
                throw ContainerizationError(.exists, message: "hostname(s) already exist: \(clashing)")
            }

            guard self.runtimePlugins.first(where: { $0.name == configuration.runtimeHandler }) != nil else {
                throw ContainerizationError(
                    .notFound,
                    message: "unable to locate runtime plugin \(configuration.runtimeHandler)"
                )
            }

            // The floor a machine needs to boot at all, the same one a
            // container with a machine of its own is held to.
            let minimumMemory: UInt64 = 200.mib()
            guard configuration.resources.memoryInBytes >= minimumMemory else {
                throw ContainerizationError(
                    .invalidArgument,
                    message: "minimum memory amount allowed is 200 MiB (got \(configuration.resources.memoryInBytes) bytes)"
                )
            }

            let path = await self.path(for: configuration.id)
            let runtimeConfig = RuntimeConfiguration(
                path: path,
                initialFilesystem: initialFilesystem,
                kernel: kernel,
                podConfiguration: configuration
            )
            try runtimeConfig.writeRuntimeConfiguration()

            await self.setPodState(configuration.id, PodState(configuration: configuration), context: context)
        }
    }

    /// What a caller holds on behalf of a container it is starting a pod for.
    ///
    /// A container placed in a pod is given these as it goes in, the way a
    /// container with a machine of its own is given them as the machine is
    /// bootstrapped. They belong to the container rather than to the pod, so
    /// they travel under its id.
    public struct ContainerStartup: Sendable {
        /// The streams the caller opened for the container.
        public var stdio: [FileHandle?]
        /// The environment the caller was asked to add to the container's.
        public var dynamicEnv: [String: String]

        public init(stdio: [FileHandle?], dynamicEnv: [String: String] = [:]) {
            self.stdio = stdio
            self.dynamicEnv = dynamicEnv
        }
    }

    /// Run a pod's machine, and the container whose start this is in it.
    ///
    /// A container's start names itself: the machine is booted around it when
    /// it is down and takes it in when it is up, with the streams and the
    /// environment the caller holds for it, which belong to the container and
    /// travel under its id. A pod's own start names every member: the machine
    /// is booted around all of them when it is down, and every member not
    /// running is then started through its own start, one after another,
    /// going on past one that fails and naming the failed at the end, which
    /// is the sandbox brought up and its containers started one by one.
    /// https://github.com/kubernetes/kubernetes/blob/master/pkg/kubelet/kuberuntime/kuberuntime_manager.go
    public func start(id: String, container: String? = nil, startup: ContainerStartup? = nil) async throws {
        log.debug("PodsService: enter", metadata: ["func": "\(#function)", "id": "\(id)"])
        defer { log.debug("PodsService: exit", metadata: ["func": "\(#function)", "id": "\(id)"]) }

        try await self.runMachine(id: id, container: container, startup: startup)
        guard container == nil else {
            return
        }
        try await self.startMembers(of: id, dynamicEnv: startup?.dynamicEnv ?? [:])
    }

    /// Start every member of the pod that is not running, each through its own
    /// start, as its client would. The streams a member binds are its start's,
    /// and this one carries none, so each runs with none; a member that fails
    /// does not keep the next from starting, and the failures are reported
    /// together.
    private func startMembers(of id: String, dynamicEnv: [String: String]) async throws {
        guard let containersService = self.containersService else {
            throw ContainerizationError(.internalError, message: "no container service to start the members of pod \(id)")
        }
        var failures = [String]()
        let members = await self.containers(of: id).sorted { $0.id < $1.id }
        for member in members where member.status != .running && member.status != .stopping {
            do {
                try await containersService.bootstrap(id: member.id, stdio: [nil, nil, nil], dynamicEnv: dynamicEnv)
                try await containersService.startProcess(id: member.id, processID: member.id)
            } catch {
                failures.append("\(member.id): \(error)")
            }
        }
        guard failures.isEmpty else {
            throw ContainerizationError(
                .internalError,
                message: "pod \(id): \(failures.count) container(s) did not start: \(failures.joined(separator: "; "))"
            )
        }
    }

    /// The machine up, holding the container named, if any. Held under the
    /// lock, so a start that boots the machine and one that joins it never
    /// race for the same machine.
    private func runMachine(id: String, container: String?, startup: ContainerStartup?) async throws {
        try await self.lock.withLock(logMetadata: ["acquirer": "\(#function)", "id": "\(id)"]) { context in
            var state = try await self._getPodState(id: id)
            var stoodDown = false
            while true {
                var running = state.client
                // The disk images the running machine holds, by its own word.
                var machineHolds: Set<String> = []

                // A machine can be gone while the service that ran it lingers:
                // stopped out of band, crashed, or torn down without the pod
                // hearing of it. A pod that offered that machine would be
                // offering one that is not there, so the client is believed
                // only while its machine answers for a sandbox that is there to
                // be used: ready, holding its containers or none yet, or
                // created, waiting for the boot the bootstrap below gives it.
                // A machine that answers stopped or shutting down is gone, and
                // its service is taken down so the pod boots a fresh machine
                // the way it booted the first. No answer at all is the query
                // failing, not the machine standing down; a fresh machine
                // booted against devices a live one still holds fails at its
                // attachments, so the start fails on the query instead and the
                // held client stands.
                //
                // A machine that answers stopping is on its way out and is left
                // to finish: its service taken down meanwhile kills it in the
                // middle of releasing what it holds. It is asked again until it
                // answers something else.
                if let held = running {
                    let observed = try await self.settledState(of: held, pod: id)
                    if observed.status == .stopped || observed.status == .shuttingDown {
                        try await self.deregister(id: id)
                        state.client = nil
                        state.state = .notReady
                        state.startedDate = nil
                        await self.setPodState(id, state, context: context)
                        running = nil
                    } else {
                        machineHolds = Set(Self.diskImages(heldBy: observed))
                    }
                }

                do {
                    guard let containersService = await self.containersService else {
                        throw ContainerizationError(.internalError, message: "no container service to place the members of pod \(id)")
                    }
                    let placed: [String]
                    if let container {
                        placed = [container]
                    } else {
                        placed = await self.containers(of: id).map(\.id).sorted()
                    }
                    try await self.refuseHeldVolumes(of: placed, in: id, machineHolds: machineHolds, containersService: containersService)

                    let client: RuntimeClient
                    var networkBootstrapInfos = [NetworkBootstrapInfo]()
                    if let running {
                        client = running
                    } else {
                        let path = await self.path(for: id)
                        // A fresh machine boots the init filesystem copied
                        // into the bundle, so the copy is brought to the
                        // image the plane names today before anything boots
                        // it; a pod made under an earlier init image would
                        // otherwise bring up that agent under this plane.
                        state.configuration = try await self.refreshInitImage(of: state.configuration, at: path)
                        await self.setPodState(id, state, context: context)
                        let runtime = state.configuration.runtimeHandler
                        guard let plugin = self.runtimePlugins.first(where: { $0.name == runtime }) else {
                            throw ContainerizationError(.notFound, message: "unable to locate runtime plugin \(runtime)")
                        }
                        try Self.registerService(
                            plugin: plugin,
                            loader: self.pluginLoader,
                            id: id,
                            path: path,
                            debug: self.debugHelpers,
                            domain: self.launchdDomainString
                        )

                        // The pod claims its addresses, which every container placed
                        // in it shares, having no network namespace of its own.
                        for n in state.configuration.networks {
                            guard let plugin = try await self.networksService?.plugin(for: n.network) else {
                                throw ContainerizationError(.internalError, message: "failed to get plugin for network \(n.network)")
                            }
                            networkBootstrapInfos.append(NetworkBootstrapInfo(plugin: plugin))
                        }
                        client = try await RuntimeClient.create(id: id, runtime: runtime)
                    }

                    // The machine is asked to run holding the container whose
                    // start this is, with its streams, which is one request
                    // whether it is coming up around it or already up and
                    // taking it in. A pod's own start names every member the
                    // pod has, each without streams: a machine booting places
                    // them all with its boot storage, where a member's root
                    // rides a virtio block device that a stop keeps attached,
                    // and a machine already up takes in the ones it does not
                    // hold.
                    var bundlePaths = [String]()
                    for member in placed {
                        bundlePaths.append(await containersService.path(for: member).path)
                    }
                    try await client.bootstrap(
                        bundlePaths: bundlePaths,
                        stdioFor: container,
                        stdio: startup?.stdio ?? [nil, nil, nil],
                        networkBootstrapInfos: networkBootstrapInfos,
                        dynamicEnv: startup?.dynamicEnv ?? [:],
                        stopsWithContainers: state.configuration.isAnonymous
                    )

                    if running == nil {
                        state.client = client
                        state.state = .ready
                        state.startedDate = Date()
                        await self.setPodState(id, state, context: context)
                    }
                    return
                } catch {
                    if running == nil {
                        try? await self.deregister(id: id)
                        throw error
                    }
                    // The machine answered running a moment ago and refuses the
                    // container now: it stood down in between, and a refusal is
                    // its own word on that, the positive verdict a fresh boot
                    // waits for. It is asked once more, which finds it stopping
                    // or stopped and retires it, and the pod boots a fresh
                    // machine; a second refusal is an error.
                    guard !stoodDown, Self.standsDown(error) else {
                        throw error
                    }
                    stoodDown = true
                }
            }
        }
    }

    /// How long a machine on its way down is given to finish.
    static let standDownTimeout: Duration = .seconds(60)

    /// Refuse to place containers whose volumes another machine holds against
    /// them, naming what holds each.
    ///
    /// Kubernetes' attach/detach controller does not attach a volume one node
    /// at a time may hold while another node holds it, and tells the pod
    /// waiting for it which pods use the volume there; the storage would refuse
    /// the attachment regardless. A machine holds a disk image through the
    /// lock Virtualization takes on a disk it attaches and the machine's
    /// virtio-scsi host takes on an image it attaches, exclusive for a mount
    /// that writes and shared for one that reads, and that lock is the one
    /// record of a holder the host keeps. So a lock this service cannot take
    /// in the mode a mount needs is another machine holding the image, unless
    /// the machine the containers go into holds it already, as it says, and
    /// shares it among them: a pod's volume is the pod's until its machine
    /// stops, whichever of its containers brought it. The lock does not say
    /// which machine holds the image, so the holders named are the running
    /// machines that say they hold it.
    /// https://github.com/kubernetes/kubernetes/blob/master/pkg/controller/volume/attachdetach/reconciler/reconciler.go
    private func refuseHeldVolumes(
        of placed: [String],
        in id: String,
        machineHolds held: Set<String>,
        containersService: ContainersService
    ) async throws {
        let all = try await containersService.list()
        let placing = Set(placed)
        let wanted = Self.volumes(of: all.filter { placing.contains($0.id) })
        for name in wanted.keys.sorted() {
            guard let volume = wanted[name], !held.contains(volume.source) else { continue }
            guard VolumesService.isHeld(image: volume.source, writes: volume.writes) else { continue }
            let holders = await self.holders(ofImage: volume.source, excluding: id)
            throw VolumeError.volumeInUse(name, containers: holders.containers, pods: holders.pods)
        }
    }

    /// What holds the disk image at `path`, by the word of every machine but
    /// the one of the pod `excluded` names.
    private func holders(ofImage path: String, excluding excluded: String) async -> (containers: [String], pods: [String]) {
        var snapshots: [PodSnapshot] = []
        for state in self.pods.values where state.configuration.id != excluded {
            snapshots.append(await self.snapshot(state))
        }
        return PodSnapshot.holders(ofImage: path, in: snapshots)
    }

    /// The disk images a machine holds by its own word, or, from a runtime
    /// that does not say, those of the volumes its containers mount.
    private static func diskImages(heldBy sandbox: SandboxSnapshot) -> [String] {
        if let images = sandbox.diskImages {
            return images
        }
        return Set(Self.volumes(of: sandbox.containers).values.map(\.source)).sorted()
    }

    /// The volumes the containers mount, by name, each with its disk image and
    /// whether any of the containers writes to it.
    private static func volumes(of containers: [ContainerSnapshot]) -> [String: (source: String, writes: Bool)] {
        var volumes: [String: (source: String, writes: Bool)] = [:]
        for container in containers {
            for mount in container.configuration.mounts where mount.isVolume {
                guard let name = mount.volumeName else { continue }
                let writes = !mount.options.contains("ro")
                volumes[name] = (mount.source, (volumes[name]?.writes ?? false) || writes)
            }
        }
        return volumes
    }

    /// What a held machine says of itself once it is not stopping, asked
    /// again while it is. No answer is the query failing, which the caller
    /// treats as it treats any failed query, rather than the machine
    /// standing down.
    private func settledState(of client: RuntimeClient, pod id: String) async throws -> SandboxSnapshot {
        let deadline = ContinuousClock.now + Self.standDownTimeout
        while true {
            guard let observed = try? await client.state() else {
                throw ContainerizationError(
                    .internalError,
                    message: "the machine of pod \(id) did not answer a state query")
            }
            guard observed.status == .stopping else {
                return observed
            }
            guard ContinuousClock.now < deadline else {
                throw ContainerizationError(
                    .invalidState,
                    message: "the machine of pod \(id) is still stopping after \(Self.standDownTimeout)")
            }
            try await Task.sleep(for: .milliseconds(100))
        }
    }

    /// Whether a running machine's refusal of a container is the machine
    /// standing down: the runtime refuses to place a container in a machine
    /// that is stopping or stopped, as an invalid state, and that reaches the
    /// pod as the cause of the failed bootstrap.
    private static func standsDown(_ error: any Error) -> Bool {
        guard let failed = error as? ContainerizationError,
            let cause = failed.cause as? ContainerizationError
        else {
            return false
        }
        return cause.code == .invalidState
    }

    /// Stop a pod's machine, and with it every container inside.
    public func stop(id: String, options: ContainerStopOptions = ContainerStopOptions(timeoutInSeconds: 5, signal: "SIGTERM")) async throws {
        log.debug("PodsService: enter", metadata: ["func": "\(#function)", "id": "\(id)"])
        defer { log.debug("PodsService: exit", metadata: ["func": "\(#function)", "id": "\(id)"]) }

        try await self.lock.withLock(logMetadata: ["acquirer": "\(#function)", "id": "\(id)"]) { context in
            var state = try await self._getPodState(id: id)
            guard let client = state.client else {
                return
            }

            try? await client.stop(options: options)
            try? await client.shutdown()
            try await self.deregister(id: id)

            state.client = nil
            state.state = .notReady
            state.startedDate = nil
            await self.setPodState(id, state, context: context)
        }
    }

    /// Take a pod away. A pod still holding containers is kept unless the
    /// caller insists, in which case the containers go with it.
    public func delete(id: String, force: Bool) async throws {
        log.debug("PodsService: enter", metadata: ["func": "\(#function)", "id": "\(id)"])
        defer { log.debug("PodsService: exit", metadata: ["func": "\(#function)", "id": "\(id)"]) }

        let members = await self.containers(of: id)
        if !members.isEmpty {
            guard force else {
                throw ContainerizationError(
                    .invalidState,
                    message: "pod \(id) holds \(members.count) container(s); stop and remove them, or force"
                )
            }
            for member in members {
                try await self.containersService?.delete(id: member.id, force: true)
            }
        }

        // Taking the last container out of a pod that was made for one is what
        // takes that pod away, so the members above may have carried this pod
        // off as they went. A pod already gone is what the caller asked for.
        guard let state = try? self._getPodState(id: id) else {
            return
        }

        try await self.stop(id: id)
        // The pod's machine logs under the log root to a file its runtime names
        // for itself and the pod, and the files rotated out of it carry that
        // name with a suffix. They go with the pod, as the kubelet takes a
        // container's logs, rotated ones included, when it removes the
        // container.
        // https://github.com/kubernetes/kubernetes/blob/master/pkg/kubelet/logs/container_log_manager.go
        let runtimeLog = "\(state.configuration.runtimeHandler)-\(id).log"
        let logRoot = self.logRoot
        await self.lock.withLock(logMetadata: ["acquirer": "\(#function)", "id": "\(id)"]) { context in
            try? FileManager.default.removeItem(at: await self.path(for: id))
            if let logRoot {
                let entries = (try? FileManager.default.contentsOfDirectory(atPath: logRoot.string)) ?? []
                for entry in entries where entry == runtimeLog || entry.hasPrefix("\(runtimeLog).") {
                    try? FileManager.default.removeItem(atPath: logRoot.appending(entry).string)
                }
            }
            await self.removePodState(id, context: context)
        }
    }

    /// Everything known about a pod, including the containers in it.
    public func inspect(id: String) async throws -> PodSnapshot {
        let state = try self._getPodState(id: id)
        return await self.snapshot(state)
    }

    /// Every pod, in a settled order.
    public func list() async -> [PodSnapshot] {
        var snapshots: [PodSnapshot] = []
        for state in self.pods.values.sorted(by: { $0.configuration.id < $1.configuration.id }) {
            snapshots.append(await self.snapshot(state))
        }
        return snapshots
    }

    /// Hold a running pod to a memory size, which its containers share.
    ///
    /// This is the runtime interface's `UpdatePodSandboxResources` for the one
    /// resource a running machine can be held to after it has booted.
    public func update(id: String, memoryInBytes: UInt64) async throws {
        let state = try self._getPodState(id: id)
        let client = try state.getClient()
        try await client.setTargetMemorySize(memoryInBytes)
    }

    /// Take away a pod a container was given for itself.
    ///
    /// A container took its machine down as it was removed, by deregistering the
    /// service that ran it, because the machine was the container's and nothing
    /// else could be in it. A pod nobody named holds the machine in its place
    /// and exists because the container needed one, so it goes the same way.
    ///
    /// A pod someone named was not given to this container. It was there before
    /// the container and is there after, so a container leaving says nothing
    /// about it. Neither does a container leaving one that others are still in:
    /// a container may be placed in a pod it was given the name of, anonymous
    /// or not, and holds it up the way any other in it would.
    ///
    /// What a pod holds is what the containers say they are in, so this is
    /// asked with the container lock held by a caller that has already taken
    /// its own container out of it. Held that way the answer cannot change
    /// between the asking and the removal, since a container joins a pod only
    /// by being created.
    public func removeIfAnonymous(id: String) async {
        guard let state = try? self._getPodState(id: id), state.configuration.isAnonymous else {
            return
        }
        guard await self.containers(of: id).isEmpty else {
            return
        }
        do {
            try await self.delete(id: id, force: true)
        } catch {
            self.log.error(
                "failed to remove the machine a container had to itself",
                metadata: ["pod": "\(id)", "error": "\(error)"])
        }
    }

    /// Take away every pod a container was given that no container is in.
    ///
    /// A pod nobody named goes as its container is removed, in the same
    /// removal and one step after the container. A control plane that stops
    /// between the two steps, or a pod that fails to go, leaves the pod
    /// holding nothing with no removal left to ask for it. So once both
    /// services are up and the containers left to remove are gone, each such
    /// pod is taken away the way a removal takes it. Nothing can place a
    /// container in one meanwhile, since this runs before the server listens.
    ///
    /// The kubelet's garbage collection removes a sandbox that holds no
    /// containers the same way, stopping it first. It keeps one that is still
    /// ready, since the pod's next container may be headed there; nothing is
    /// headed for a pod that was made for a container that is gone.
    /// https://github.com/kubernetes/kubernetes/blob/master/pkg/kubelet/kuberuntime/kuberuntime_gc.go
    public func removeEmptyAnonymousPods() async {
        for id in self.pods.keys.sorted() {
            await self.removeIfAnonymous(id: id)
        }
    }

    private func snapshot(_ state: PodState) async -> PodSnapshot {
        let members = await self.containers(of: state.configuration.id)
        var networks: [Attachment] = []
        // A pod is ready when its machine is, which is what the machine says
        // rather than what it was last told to do: a machine nobody named goes
        // down on its own once the last container in it has stopped, and a pod
        // that answered ready after that would be offering a machine that is
        // not there.
        var ready = false
        var diskImages: [String] = []
        if let client = state.client, let sandbox = try? await client.state() {
            networks = sandbox.networks
            ready = sandbox.status == .ready
            diskImages = Self.diskImages(heldBy: sandbox)
        }
        return PodSnapshot(
            configuration: state.configuration,
            state: state.state == .ready && ready ? .ready : .notReady,
            networks: networks,
            containers: members.map { $0.id }.sorted(),
            startedDate: state.startedDate,
            diskImages: diskImages
        )
    }

    private func containers(of id: String) async -> [ContainerSnapshot] {
        guard let containersService = self.containersService else {
            return []
        }
        let all = (try? await containersService.list()) ?? []
        return all.filter { $0.configuration.pod == id }
    }

    private static func registerService(
        plugin: Plugin,
        loader: PluginLoader,
        id: String,
        path: URL,
        debug: Bool,
        domain: String
    ) throws {
        let args = [
            "start",
            "--root", path.path,
            "--uuid", id,
            debug ? "--debug" : nil,
        ].compactMap { $0 }
        try loader.registerWithLaunchd(
            plugin: plugin,
            pluginStateRoot: path,
            args: args,
            instanceId: id
        )
    }

    /// Take a pod's service out of launchd, and wait until it is gone: a
    /// service registered under the same label meanwhile would be the old
    /// one, still being torn down, and the pod's next machine would be
    /// looked for in a process on its way out.
    private func deregister(id: String) async throws {
        let runtime = (try? self._getPodState(id: id).configuration.runtimeHandler) ?? Self.runtimeHandler
        let label = Self.fullLaunchdServiceLabel(
            domain: self.launchdDomainString, runtimeName: runtime, instanceId: id)
        try await ServiceManager.deregisterAndWait(fullServiceLabel: label)
    }

    private func setPodState(_ id: String, _ state: PodState, context: AsyncLock.Context) async {
        self.pods[id] = state
    }

    private func removePodState(_ id: String, context: AsyncLock.Context) async {
        self.pods.removeValue(forKey: id)
    }

    private func _getPodState(id: String) throws -> PodState {
        guard let state = self.pods[id] else {
            throw ContainerizationError(.notFound, message: "pod with ID \(id) not found")
        }
        return state
    }
}
