import Distributed
import Foundation

/// Unique identity for a distributed actor within the Massive system.
///
/// Encodes the actor's service name and unique instance identifier.
/// Well-known IDs provide predictable addresses for service actors
/// that both CLI and IDE can resolve.
public struct MassiveActorID: Hashable, Sendable, Codable {
    /// Well-known service name (e.g., "account-manager").
    public let serviceName: String

    /// Unique instance identifier.
    public let instanceID: UUID

    public init(serviceName: String, instanceID: UUID = UUID()) {
        self.serviceName = serviceName
        self.instanceID = instanceID
    }
}

// Well-known IDs are defined by consumers via extensions.
// e.g. extension MassiveActorID { static let myService = ... }
