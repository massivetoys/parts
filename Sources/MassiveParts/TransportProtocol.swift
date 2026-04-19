import Foundation

/// Client-side transport for sending distributed actor calls to a remote host.
public protocol MassiveTransportClient: Sendable {
    /// Sends a serialized call envelope and returns the serialized result envelope.
    func send(_ request: Data) async throws -> Data
}

/// A transport that supports streaming via XPC endpoint injection.
///
/// The client creates an anonymous `NSXPCListener`, passes its endpoint
/// alongside the request, and the server connects back to push events.
public protocol StreamableTransport: MassiveTransportClient {
    func sendWithStream(_ request: Data, endpoint: NSXPCListenerEndpoint) async throws -> Data
}

/// Server-side transport that receives incoming distributed actor calls.
public protocol MassiveTransportServer: Sendable {
    func setRequestHandler(_ handler: @escaping @Sendable (Data) async -> Data) async
    func start() async throws
    func stop() async
}

/// Loopback transport for in-process use and testing.
///
/// Routes calls directly to a local actor system without serialization overhead.
public final class LoopbackTransport: MassiveTransportClient, @unchecked Sendable {
    private let serverSystem: MassiveActorSystem

    public init(serverSystem: MassiveActorSystem) {
        self.serverSystem = serverSystem
    }

    public func send(_ request: Data) async throws -> Data {
        await serverSystem.handleIncomingCall(request)
    }
}
