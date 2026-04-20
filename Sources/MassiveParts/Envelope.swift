import Foundation

/// Wire format for a distributed method call sent from client to server.
public struct CallEnvelope: Codable, Sendable {
    /// Version of the actor protocol the sender was built against. Opaque to
    /// MassiveParts — callers pick the meaning (see `MassiveActorSystem.init`).
    public let protocolVersion: String

    /// Unique identifier for this call, used to match request to response.
    public let callID: UUID

    /// The actor being called.
    public let actorID: MassiveActorID

    /// The target method identifier (mangled name from RemoteCallTarget).
    public let target: String

    /// JSON-encoded arguments, one Data per argument in declaration order.
    public let arguments: [Data]

    public init(protocolVersion: String, callID: UUID, actorID: MassiveActorID, target: String, arguments: [Data]) {
        self.protocolVersion = protocolVersion
        self.callID = callID
        self.actorID = actorID
        self.target = target
        self.arguments = arguments
    }
}

/// Wire format for a distributed method call response sent from server to client.
public struct ResultEnvelope: Codable, Sendable {
    /// Matches the callID of the corresponding CallEnvelope.
    public let callID: UUID

    /// JSON-encoded return value. Nil for void-returning methods.
    public let value: Data?

    /// If the call threw, a description of the error.
    public let errorDescription: String?

    public var isSuccess: Bool { errorDescription == nil }

    public init(callID: UUID, value: Data?, errorDescription: String?) {
        self.callID = callID
        self.value = value
        self.errorDescription = errorDescription
    }

    public static func success(callID: UUID, value: Data? = nil) -> ResultEnvelope {
        ResultEnvelope(callID: callID, value: value, errorDescription: nil)
    }

    public static func failure(callID: UUID, error: String) -> ResultEnvelope {
        ResultEnvelope(callID: callID, value: nil, errorDescription: error)
    }
}
