import Distributed
import Foundation
import os

/// A distributed actor system supporting local (in-process) and remote (XPC) actor resolution.
///
/// On the server side, actors are created locally and registered with the system.
/// On the client side, actors are resolved as remote proxies that forward calls
/// through the configured transport.
public final class MassiveActorSystem: DistributedActorSystem, @unchecked Sendable {
    public typealias ActorID = MassiveActorID
    public typealias InvocationEncoder = MassiveInvocationEncoder
    public typealias InvocationDecoder = MassiveInvocationDecoder
    public typealias ResultHandler = MassiveResultHandler
    public typealias SerializationRequirement = any Codable

    private let lock = OSAllocatedUnfairLock(initialState: State())
    private let transport: (any MassiveTransportClient)?
    private let protocolVersion: String
    private let logger = Logger(subsystem: "massive-parts", category: "actor-system")

    /// Pending stream endpoint for the next `remoteCall` (client side).
    /// Consumed atomically by `sendCall` so only one call gets the stream.
    private let pendingStream = OSAllocatedUnfairLock(initialState: nil as NSXPCListenerEndpoint?)

    private struct State {
        var localActors: [MassiveActorID: any DistributedActor] = [:]
        var preparedIDs: [MassiveActorID] = []
    }

    /// Creates a server-side (or in-process) actor system with no outbound transport.
    ///
    /// `protocolVersion` is echoed in every envelope and compared on the server
    /// side — a mismatch rejects the call before dispatch. Defaults to the hash
    /// of the MassiveParts source, which detects wire-format drift. Consumers
    /// with additional contract surface (distributed-actor protocols, envelope
    /// payload types) should compose their own string that combines this hash
    /// with a hash of that surface.
    public init(protocolVersion: String) {
        self.transport = nil
        self.protocolVersion = protocolVersion
    }

    /// Creates a client-side actor system with a transport for remote calls.
    /// See ``init(protocolVersion:)`` for the meaning of `protocolVersion`.
    public init(
        transport: any MassiveTransportClient,
        protocolVersion: String
    ) {
        self.transport = transport
        self.protocolVersion = protocolVersion
    }

    // MARK: - Well-Known ID Registration

    /// Queues a well-known ID to be assigned to the next actor created.
    ///
    /// Call immediately before creating a distributed actor:
    /// ```swift
    /// system.prepareID(.myService)
    /// let service = MyServiceActor(actorSystem: system)
    /// // service.id == .myService
    /// ```
    public func prepareID(_ id: MassiveActorID) {
        lock.withLock { state in
            state.preparedIDs.append(id)
        }
    }

    // MARK: - DistributedActorSystem: Identity Management

    public func resolve<Act>(id: MassiveActorID, as actorType: Act.Type) throws -> Act?
        where Act: DistributedActor, Act.ID == MassiveActorID
    {
        lock.withLock { state in
            state.localActors[id] as? Act
        }
    }

    public func assignID<Act>(_ actorType: Act.Type) -> MassiveActorID
        where Act: DistributedActor, Act.ID == MassiveActorID
    {
        lock.withLock { state in
            if !state.preparedIDs.isEmpty {
                return state.preparedIDs.removeFirst()
            }
            return MassiveActorID(
                serviceName: "\(actorType)",
                instanceID: UUID()
            )
        }
    }

    public func actorReady<Act>(_ actor: Act)
        where Act: DistributedActor, Act.ID == MassiveActorID
    {
        lock.withLock { state in
            state.localActors[actor.id] = actor
        }
        logger.debug("Actor ready: \(actor.id.serviceName) (\(actor.id.instanceID))")
    }

    public func resignID(_ id: MassiveActorID) {
        lock.withLock { state in
            _ = state.localActors.removeValue(forKey: id)
        }
        logger.debug("Actor resigned: \(id.serviceName) (\(id.instanceID))")
    }

    // MARK: - DistributedActorSystem: Remote Calls

    public func makeInvocationEncoder() -> MassiveInvocationEncoder {
        MassiveInvocationEncoder()
    }

    public func remoteCall<Act, Err, Res>(
        on actor: Act,
        target: RemoteCallTarget,
        invocation: inout MassiveInvocationEncoder,
        throwing errorType: Err.Type,
        returning returnType: Res.Type
    ) async throws -> Res
        where Act: DistributedActor,
              Act.ID == MassiveActorID,
              Err: Error,
              Res: Codable
    {
        guard let transport else {
            throw MassiveActorSystemError.noTransport
        }

        let envelope = CallEnvelope(
            protocolVersion: protocolVersion,
            callID: UUID(),
            actorID: actor.id,
            target: target.identifier,
            arguments: invocation.arguments
        )

        let responseData = try await sendCall(envelope, via: transport)
        let result = try JSONDecoder().decode(ResultEnvelope.self, from: responseData)

        if let errorDesc = result.errorDescription {
            throw MassiveActorSystemError.remoteError(errorDesc)
        }

        guard let valueData = result.value else {
            throw MassiveActorSystemError.decodingFailed("Expected return value but got nil")
        }

        return try JSONDecoder().decode(Res.self, from: valueData)
    }

    public func remoteCallVoid<Act, Err>(
        on actor: Act,
        target: RemoteCallTarget,
        invocation: inout MassiveInvocationEncoder,
        throwing errorType: Err.Type
    ) async throws
        where Act: DistributedActor,
              Act.ID == MassiveActorID,
              Err: Error
    {
        guard let transport else {
            throw MassiveActorSystemError.noTransport
        }

        let envelope = CallEnvelope(
            protocolVersion: protocolVersion,
            callID: UUID(),
            actorID: actor.id,
            target: target.identifier,
            arguments: invocation.arguments
        )

        let responseData = try await sendCall(envelope, via: transport)
        let result = try JSONDecoder().decode(ResultEnvelope.self, from: responseData)

        if let errorDesc = result.errorDescription {
            throw MassiveActorSystemError.remoteError(errorDesc)
        }
    }

    // MARK: - Server-Side: Handling Incoming Calls

    /// Processes a serialized call envelope and returns a serialized result.
    ///
    /// Called by transport server implementations when they receive a request.
    public func handleIncomingCall(_ requestData: Data) async -> Data {
        let encoder = JSONEncoder()
        let decoder = JSONDecoder()

        let envelope: CallEnvelope
        do {
            envelope = try decoder.decode(CallEnvelope.self, from: requestData)
        } catch {
            let result = ResultEnvelope.failure(
                callID: UUID(),
                error: "Failed to decode call envelope: \(error)"
            )
            return (try? encoder.encode(result)) ?? Data()
        }

        // Reject clients built against a different contract version.
        guard envelope.protocolVersion == protocolVersion else {
            let result = ResultEnvelope.failure(
                callID: envelope.callID,
                error: "Protocol version mismatch: client=\(envelope.protocolVersion) server=\(protocolVersion). Restart the agent."
            )
            return (try? encoder.encode(result)) ?? Data()
        }

        let actor: (any DistributedActor)? = lock.withLock { state in
            state.localActors[envelope.actorID]
        }

        guard let actor else {
            let result = ResultEnvelope.failure(
                callID: envelope.callID,
                error: "Actor not found: \(envelope.actorID.serviceName)"
            )
            return (try? encoder.encode(result)) ?? Data()
        }

        let target = RemoteCallTarget(envelope.target)
        var invocationDecoder = MassiveInvocationDecoder(arguments: envelope.arguments)
        let resultHandler = MassiveResultHandler()

        do {
            try await executeDistributedTarget(
                on: actor,
                target: target,
                invocationDecoder: &invocationDecoder,
                handler: resultHandler
            )
        } catch {
            let result = ResultEnvelope.failure(
                callID: envelope.callID,
                error: String(describing: error)
            )
            return (try? encoder.encode(result)) ?? Data()
        }

        if let errorDesc = resultHandler.errorDescription {
            let result = ResultEnvelope.failure(callID: envelope.callID, error: errorDesc)
            return (try? encoder.encode(result)) ?? Data()
        }

        let result = ResultEnvelope.success(callID: envelope.callID, value: resultHandler.resultData)
        return (try? encoder.encode(result)) ?? Data()
    }

    // MARK: - Streaming

    /// Processes a streaming call: sets up the reverse XPC connection sink,
    /// then executes the call with the sink available via `StreamContext`.
    public func handleStreamingCall(_ requestData: Data, endpoint: NSXPCListenerEndpoint) async -> Data {
        let sink = RawStreamSink(endpoint: endpoint)
        let result = await StreamContext.$_rawSink.withValue(sink) {
            await handleIncomingCall(requestData)
        }
        sink.finishIfNeeded()
        return result
    }

    /// Execute a distributed actor call with a streaming channel attached.
    ///
    /// The server-side actor can access the stream via `StreamContext.sink(for:)`.
    /// Wraps exactly one distributed actor call — the first `remoteCall` in the
    /// closure consumes the stream endpoint.
    ///
    /// ```swift
    /// let (result, progress) = try await system.withStream(of: DownloadProgress.self) {
    ///     try await manager.startDownload(version: "16.0")
    /// }
    /// for await event in progress {
    ///     handleProgress(event)
    /// }
    /// ```
    public func withStream<Element: Decodable & Sendable, Result>(
        of type: Element.Type,
        operation: @Sendable () async throws -> Result
    ) async throws -> (result: Result, stream: StreamChannel<Element>) {
        let channel = StreamChannel<Element>()
        pendingStream.withLock { $0 = channel.endpoint }
        let result = try await operation()
        return (result, channel)
    }

    // MARK: - Observation

    /// Observe a distributed actor's state as an `AsyncSequence`.
    ///
    /// Wraps ``withStream(of:operation:)`` for the common subscribe pattern:
    /// the operation calls a distributed method that registers the stream as
    /// a subscriber (via ``ObservableState/subscribe()``), and the returned
    /// channel yields every subsequent state change.
    ///
    /// ```swift
    /// let statuses = try await system.observe(AccountStatus.self) {
    ///     try await accountManager.subscribeToStatus()
    /// }
    /// for await status in statuses {
    ///     updateUI(status)
    /// }
    /// ```
    public func observe<T: Decodable & Sendable>(
        _ type: T.Type,
        subscribing operation: @Sendable () async throws -> Void
    ) async throws -> StreamChannel<T> {
        let (_, channel) = try await withStream(of: type, operation: operation)
        return channel
    }

    // MARK: - Private

    private func sendCall(
        _ envelope: CallEnvelope,
        via transport: any MassiveTransportClient
    ) async throws -> Data {
        let requestData: Data
        do {
            requestData = try JSONEncoder().encode(envelope)
        } catch {
            throw MassiveActorSystemError.encodingFailed("Failed to encode call envelope: \(error)")
        }
        do {
            // Atomically take the pending stream endpoint (if any).
            let endpoint = pendingStream.withLock { state -> NSXPCListenerEndpoint? in
                let ep = state
                state = nil
                return ep
            }
            if let endpoint, let streamable = transport as? StreamableTransport {
                return try await streamable.sendWithStream(requestData, endpoint: endpoint)
            }
            return try await transport.send(requestData)
        } catch let error as MassiveActorSystemError {
            throw error
        } catch {
            throw MassiveActorSystemError.transportFailed(String(describing: error))
        }
    }
}
