import Foundation
import os

// MARK: - Stream Callback Protocol

/// @objc protocol for server→client event delivery over a reverse XPC connection.
///
/// The client creates an anonymous `NSXPCListener` exporting this protocol.
/// The server connects back through the listener's endpoint and pushes events.
@objc public protocol MassiveStreamProtocol {
    /// Delivers a single encoded event to the client.
    func handleEvent(_ data: Data)
    /// Signals successful stream completion.
    func streamDidFinish()
    /// Signals stream failure.
    func streamDidFail(_ errorDescription: String)
}

// MARK: - StreamChannel (Client Side)

/// Receives streamed events from a remote actor as an `AsyncSequence`.
///
/// Creates an anonymous XPC listener whose `endpoint` is sent to the server.
/// The server connects back through this endpoint to push events.
///
/// ```swift
/// let (result, progress) = try await system.withStream(of: DownloadProgress.self) {
///     try await manager.startDownload(version: "16.0")
/// }
/// for await event in progress {
///     updateUI(event)
/// }
/// ```
public final class StreamChannel<Element: Decodable & Sendable>: AsyncSequence, @unchecked Sendable {
    public typealias AsyncIterator = AsyncStream<Element>.AsyncIterator

    /// The endpoint to pass to the server for reverse connection.
    public let endpoint: NSXPCListenerEndpoint

    private let listener: NSXPCListener
    private let stream: AsyncStream<Element>
    private let handler: StreamListenerHandler  // prevent dealloc

    public init() {
        let listener = NSXPCListener.anonymous()
        var cont: AsyncStream<Element>.Continuation!
        let stream = AsyncStream<Element> { cont = $0 }
        let continuation = cont!

        let handler = StreamListenerHandler(
            onEvent: { data in
                guard let value = try? JSONDecoder().decode(Element.self, from: data) else { return }
                continuation.yield(value)
            },
            onFinish: {
                continuation.finish()
            },
            onFail: { _ in
                continuation.finish()
            }
        )

        listener.delegate = handler
        listener.resume()

        self.listener = listener
        self.endpoint = listener.endpoint
        self.stream = stream
        self.handler = handler
    }

    public func makeAsyncIterator() -> AsyncStream<Element>.AsyncIterator {
        stream.makeAsyncIterator()
    }
}

// MARK: - StreamListenerHandler

/// Non-generic `NSXPCListenerDelegate` that accepts the server's reverse connection.
private final class StreamListenerHandler: NSObject, NSXPCListenerDelegate, @unchecked Sendable {
    let onEvent: @Sendable (Data) -> Void
    let onFinish: @Sendable () -> Void
    let onFail: @Sendable (String) -> Void

    init(
        onEvent: @escaping @Sendable (Data) -> Void,
        onFinish: @escaping @Sendable () -> Void,
        onFail: @escaping @Sendable (String) -> Void
    ) {
        self.onEvent = onEvent
        self.onFinish = onFinish
        self.onFail = onFail
    }

    func listener(
        _ listener: NSXPCListener,
        shouldAcceptNewConnection connection: NSXPCConnection
    ) -> Bool {
        connection.exportedInterface = NSXPCInterface(with: MassiveStreamProtocol.self)
        connection.exportedObject = StreamCallbackReceiver(
            onEvent: onEvent,
            onFinish: onFinish,
            onFail: onFail
        )
        connection.resume()
        return true
    }
}

/// Receives callbacks from the server's reverse XPC connection.
private final class StreamCallbackReceiver: NSObject, MassiveStreamProtocol, @unchecked Sendable {
    let onEvent: @Sendable (Data) -> Void
    let onFinish: @Sendable () -> Void
    let onFail: @Sendable (String) -> Void

    init(
        onEvent: @escaping @Sendable (Data) -> Void,
        onFinish: @escaping @Sendable () -> Void,
        onFail: @escaping @Sendable (String) -> Void
    ) {
        self.onEvent = onEvent
        self.onFinish = onFinish
        self.onFail = onFail
    }

    func handleEvent(_ data: Data) { onEvent(data) }
    func streamDidFinish() { onFinish() }
    func streamDidFail(_ errorDescription: String) { onFail(errorDescription) }
}

// MARK: - RawStreamSink

/// Untyped server-side handle for pushing encoded events to a client.
///
/// By default, the sink is "active" and the system will automatically finish it
/// when the distributed call completes. Call ``detach()`` to take ownership —
/// the system's auto-finish becomes a no-op and the new owner is responsible
/// for calling ``finish()`` when done.
public final class RawStreamSink: @unchecked Sendable {
    private let connection: NSXPCConnection
    private let state = OSAllocatedUnfairLock(initialState: SinkLifecycle.active)
    private let _onInvalidation = OSAllocatedUnfairLock<(@Sendable () -> Void)?>(initialState: nil)
    private let logger = Logger(subsystem: "massive-parts", category: "stream-sink")

    private enum SinkLifecycle {
        case active    // owned by the system, finishIfNeeded will fire
        case detached  // owned by caller (e.g. ObservableState), finishIfNeeded is no-op
        case finished  // terminal state
    }

    public init(endpoint: NSXPCListenerEndpoint) {
        let conn = NSXPCConnection(listenerEndpoint: endpoint)
        conn.remoteObjectInterface = NSXPCInterface(with: MassiveStreamProtocol.self)
        conn.resume()
        self.connection = conn

        conn.invalidationHandler = { [weak self] in
            guard let self else { return }
            let callback = self._onInvalidation.withLock { cb -> (@Sendable () -> Void)? in
                let result = cb
                cb = nil
                return result
            }
            callback?()
        }
    }

    deinit {
        _onInvalidation.withLock { $0 = nil }
        finishIfNeeded()
        connection.invalidate()
    }

    /// Called when the underlying XPC connection is invalidated (client disconnected).
    public var onInvalidation: (@Sendable () -> Void)? {
        get { _onInvalidation.withLock { $0 } }
        set { _onInvalidation.withLock { $0 = newValue } }
    }

    /// Takes ownership of this sink, preventing automatic lifecycle management.
    ///
    /// After detaching, ``finishIfNeeded()`` becomes a no-op. The new owner
    /// must call ``finish()`` when the sink is no longer needed.
    public func detach() {
        state.withLock { s in
            if case .active = s { s = .detached }
        }
    }

    public func send(_ data: Data) {
        let isFinished = state.withLock { s in
            if case .finished = s { return true }
            return false
        }
        guard !isFinished else { return }
        guard let proxy = connection.remoteObjectProxy as? MassiveStreamProtocol else {
            logger.error("Failed to get stream callback proxy")
            return
        }
        proxy.handleEvent(data)
    }

    /// Explicitly finish the stream. Works regardless of lifecycle state.
    public func finish() {
        let shouldSend = state.withLock { s -> Bool in
            if case .finished = s { return false }
            s = .finished
            return true
        }
        guard shouldSend else { return }
        guard let proxy = connection.remoteObjectProxy as? MassiveStreamProtocol else { return }
        proxy.streamDidFinish()
    }

    public func fail(_ description: String) {
        let shouldSend = state.withLock { s -> Bool in
            if case .finished = s { return false }
            s = .finished
            return true
        }
        guard shouldSend else { return }
        guard let proxy = connection.remoteObjectProxy as? MassiveStreamProtocol else { return }
        proxy.streamDidFail(description)
    }

    /// Called by the system after a streaming distributed call completes.
    /// No-op if the sink has been detached or already finished.
    func finishIfNeeded() {
        let shouldFinish = state.withLock { s -> Bool in
            if case .active = s {
                s = .finished
                return true
            }
            return false
        }
        guard shouldFinish else { return }
        guard let proxy = connection.remoteObjectProxy as? MassiveStreamProtocol else { return }
        proxy.streamDidFinish()
    }
}

// MARK: - StreamSink (Typed Server Side)

/// Typed server-side handle for pushing events to a connected client.
///
/// Obtained inside a distributed actor method that was invoked as a streaming call:
/// ```swift
/// distributed func download(version: String) async throws -> DownloadResult {
///     guard let sink = StreamContext.sink(for: DownloadProgress.self) else {
///         throw MyError.streamRequired
///     }
///     sink.send(.started)
///     // ...
///     sink.finish()
///     return .success
/// }
/// ```
public struct StreamSink<Element: Encodable & Sendable>: Sendable {
    let raw: RawStreamSink

    init(raw: RawStreamSink) {
        self.raw = raw
    }

    /// Push a single event to the client.
    public func send(_ value: Element) {
        guard let data = try? JSONEncoder().encode(value) else { return }
        raw.send(data)
    }

    /// Signal successful completion of the stream.
    public func finish() {
        raw.finish()
    }

    /// Signal stream failure.
    public func finish(throwing error: Error) {
        raw.fail(String(describing: error))
    }
}

// MARK: - StreamContext

/// Task-local access to streaming state for distributed actor methods.
public enum StreamContext {
    /// The raw sink for the current streaming call (server side).
    @TaskLocal public static var _rawSink: RawStreamSink?

    /// Get a typed stream sink for the current call.
    ///
    /// Returns `nil` if this call was not initiated as a streaming call.
    public static func sink<T: Encodable & Sendable>(for type: T.Type) -> StreamSink<T>? {
        guard let raw = _rawSink else { return nil }
        return StreamSink(raw: raw)
    }
}
