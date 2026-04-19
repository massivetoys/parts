import Distributed
import Foundation

/// Errors originating from the Massive distributed actor system transport layer.
public enum MassiveActorSystemError: DistributedActorSystemError, Sendable {
    case noTransport
    case actorNotFound(MassiveActorID)
    case encodingFailed(String)
    case decodingFailed(String)
    case remoteError(String)
    case missingArgument(index: Int)
    case transportFailed(String)
    case versionMismatch(client: String, server: String)
    case noStreamContext
}

extension MassiveActorSystemError: LocalizedError {
    public var errorDescription: String? {
        switch self {
        case .noTransport:
            "No transport configured for remote calls"
        case let .actorNotFound(id):
            "Actor not found: \(id.serviceName) (\(id.instanceID))"
        case let .encodingFailed(reason):
            "Encoding failed: \(reason)"
        case let .decodingFailed(reason):
            "Decoding failed: \(reason)"
        case let .remoteError(description):
            "Remote error: \(description)"
        case let .missingArgument(index):
            "Missing argument at index \(index)"
        case let .transportFailed(reason):
            "Transport failed: \(reason)"
        case let .versionMismatch(client, server):
            "Protocol version mismatch (client: \(client), server: \(server)) — restart the agent"
        case .noStreamContext:
            "subscribe() called outside a streaming context — use system.observe() or system.withStream() on the client side"
        }
    }
}
