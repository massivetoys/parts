import Foundation
import os

/// The @objc protocol bridging distributed actor calls over XPC.
///
/// Both the server (exporter) and clients (consumer) use this protocol
/// to exchange serialized distributed actor calls over NSXPCConnection.
@objc public protocol MassiveXPCProtocol {
    func handleRequest(_ data: Data, reply: @escaping (Data) -> Void)
    func handleStreamRequest(_ data: Data, callbackEndpoint: NSXPCListenerEndpoint, reply: @escaping (Data) -> Void)
}

/// XPC client transport for connecting to a distributed actor host over Mach services.
public final class XPCTransportClient: StreamableTransport, @unchecked Sendable {
    private let machServiceName: String
    private let logger = Logger(subsystem: "massive-parts", category: "xpc-transport")
    private let lock = NSLock()
    private var _connection: NSXPCConnection?

    public init(machServiceName: String) {
        self.machServiceName = machServiceName
    }

    deinit {
        lock.lock()
        _connection?.invalidate()
        _connection = nil
        lock.unlock()
    }

    private func connection() -> NSXPCConnection {
        lock.lock()
        defer { lock.unlock() }

        if let existing = _connection {
            return existing
        }

        let conn = NSXPCConnection(machServiceName: machServiceName)
        conn.remoteObjectInterface = NSXPCInterface(with: MassiveXPCProtocol.self)

        conn.interruptionHandler = { [weak self, logger] in
            logger.warning("XPC connection interrupted")
            self?.resetConnection()
        }
        conn.invalidationHandler = { [weak self, logger] in
            logger.info("XPC connection invalidated")
            self?.resetConnection()
        }

        conn.resume()
        _connection = conn
        logger.info("XPC connection established to \(self.machServiceName)")
        return conn
    }

    private func resetConnection() {
        lock.lock()
        _connection = nil
        lock.unlock()
    }

    public func send(_ request: Data) async throws -> Data {
        let conn = connection()

        return try await withCheckedThrowingContinuation { continuation in
            let proxy = conn.remoteObjectProxyWithErrorHandler { [logger] error in
                logger.error("XPC proxy error: \(error.localizedDescription)")
                continuation.resume(throwing: MassiveActorSystemError.transportFailed(error.localizedDescription))
            }

            guard let service = proxy as? MassiveXPCProtocol else {
                continuation.resume(throwing: MassiveActorSystemError.transportFailed("Failed to get XPC remote object proxy"))
                return
            }

            service.handleRequest(request) { responseData in
                continuation.resume(returning: responseData)
            }
        }
    }

    public func sendWithStream(_ request: Data, endpoint: NSXPCListenerEndpoint) async throws -> Data {
        let conn = connection()

        return try await withCheckedThrowingContinuation { continuation in
            let proxy = conn.remoteObjectProxyWithErrorHandler { [logger] error in
                logger.error("XPC stream proxy error: \(error.localizedDescription)")
                continuation.resume(throwing: MassiveActorSystemError.transportFailed(error.localizedDescription))
            }

            guard let service = proxy as? MassiveXPCProtocol else {
                continuation.resume(throwing: MassiveActorSystemError.transportFailed("Failed to get XPC remote object proxy"))
                return
            }

            service.handleStreamRequest(request, callbackEndpoint: endpoint) { responseData in
                continuation.resume(returning: responseData)
            }
        }
    }

    /// Check whether the remote host is reachable by sending an empty ping.
    /// The host will return an error envelope (can't decode empty data)
    /// but that proves connectivity.
    public func isReachable() async -> Bool {
        do {
            _ = try await send(Data())
            return true
        } catch {
            return false
        }
    }
}
