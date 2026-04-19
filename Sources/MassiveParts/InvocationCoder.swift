import Distributed
import Foundation

// MARK: - Encoder

/// Encodes a distributed method invocation into serializable components.
public struct MassiveInvocationEncoder: DistributedTargetInvocationEncoder {
    public typealias SerializationRequirement = any Codable

    private let encoder = JSONEncoder()
    public var arguments: [Data] = []

    public init() {}

    public mutating func recordGenericSubstitution<T>(_ type: T.Type) throws {}

    public mutating func recordArgument<Value: Codable>(
        _ argument: RemoteCallArgument<Value>
    ) throws {
        do {
            let data = try encoder.encode(argument.value)
            arguments.append(data)
        } catch {
            throw MassiveActorSystemError.encodingFailed(
                "Failed to encode argument '\(argument.label ?? "unknown")': \(error)"
            )
        }
    }

    public mutating func recordReturnType<R: Codable>(_ type: R.Type) throws {}
    public mutating func recordErrorType<E: Error>(_ type: E.Type) throws {}
    public mutating func doneRecording() throws {}
}

// MARK: - Decoder

/// Decodes a distributed method invocation from serialized argument data.
public struct MassiveInvocationDecoder: DistributedTargetInvocationDecoder {
    public typealias SerializationRequirement = any Codable

    private let decoder: JSONDecoder
    private let arguments: [Data]
    private var argumentIndex: Int = 0

    public init(arguments: [Data], decoder: JSONDecoder = JSONDecoder()) {
        self.arguments = arguments
        self.decoder = decoder
    }

    public mutating func decodeGenericSubstitutions() throws -> [any Any.Type] { [] }

    public mutating func decodeNextArgument<Argument: Codable>() throws -> Argument {
        guard argumentIndex < arguments.count else {
            throw MassiveActorSystemError.missingArgument(index: argumentIndex)
        }
        let data = arguments[argumentIndex]
        argumentIndex += 1
        do {
            return try decoder.decode(Argument.self, from: data)
        } catch {
            throw MassiveActorSystemError.decodingFailed(
                "Failed to decode argument at index \(argumentIndex - 1): \(error)"
            )
        }
    }

    public mutating func decodeReturnType() throws -> (any Any.Type)? { nil }
    public mutating func decodeErrorType() throws -> (any Any.Type)? { nil }
}

// MARK: - Result Handler

/// Captures the result of executing a distributed target on the server side.
public final class MassiveResultHandler: DistributedTargetInvocationResultHandler, @unchecked Sendable {
    public typealias SerializationRequirement = any Codable
 
    private let encoder = JSONEncoder()
    public private(set) var resultData: Data?
    public private(set) var errorDescription: String?

    public init() {}

    public func onReturn<Success: Codable>(value: Success) async throws {
        resultData = try encoder.encode(value)
    }

    public func onReturnVoid() async throws {
        resultData = nil
    }

    public func onThrow<Err: Error>(error: Err) async throws {
        errorDescription = String(describing: error)
    }
}
