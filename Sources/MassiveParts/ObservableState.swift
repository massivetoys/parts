import Foundation
import os

/// Server-side container for state that should be observable across process boundaries.
///
/// Wraps a `Codable & Sendable` value and fans out changes to all subscribed
/// clients over streaming XPC channels. Clients receive the current value
/// immediately on subscribe, then every subsequent change.
///
/// ```swift
/// // Server-side distributed actor
/// public distributed actor AccountManager {
///     private let _status = ObservableState<AccountStatus>(.signedOut)
///
///     public distributed func subscribeToStatus() throws {
///         try _status.subscribe()
///     }
///
///     private func didSignIn(_ info: AppleAccountInfo) {
///         _status.value = .signedIn(info)  // fans out to all subscribers
///     }
/// }
/// ```
///
/// ```swift
/// // Client-side
/// let statuses = try await system.observe(AccountStatus.self) {
///     try await accountManager.subscribeToStatus()
/// }
/// for await status in statuses {
///     updateUI(status)
/// }
/// ```
public final class ObservableState<Value: Codable & Sendable>: @unchecked Sendable {
    private let lock: OSAllocatedUnfairLock<Inner>
    private let logger = Logger(subsystem: "massive-parts", category: "observable-state")

    private struct Inner {
        var value: Value
        var subscribers: [UUID: RawStreamSink] = [:]
    }

    public init(_ initial: Value) {
        self.lock = OSAllocatedUnfairLock(initialState: Inner(value: initial))
    }

    deinit {
        let sinks = lock.withLock { Array($0.subscribers.values) }
        for sink in sinks {
            sink.finish()
        }
    }

    /// The current value. Setting this fans out the new value to all subscribers.
    public var value: Value {
        get { lock.withLock { $0.value } }
        set {
            let (encoded, sinks) = lock.withLock { state -> (Data?, [RawStreamSink]) in
                state.value = newValue
                let data = try? JSONEncoder().encode(newValue)
                return (data, Array(state.subscribers.values))
            }
            guard let encoded else {
                logger.error("Failed to encode observable value for fan-out")
                return
            }
            for sink in sinks {
                sink.send(encoded)
            }
        }
    }

    /// Register the current streaming call as a subscriber.
    ///
    /// Must be called from within a distributed actor method that was invoked
    /// through a streaming channel (i.e., the client used `system.observe`
    /// or `system.withStream`). The subscriber receives the current value
    /// immediately, then every subsequent change.
    ///
    /// Subscribers are automatically removed when the client disconnects.
    ///
    /// - Throws: ``MassiveActorSystemError/noTransport`` if called outside a streaming context.
    public func subscribe() throws {
        guard let sink = StreamContext._rawSink else {
            throw MassiveActorSystemError.noStreamContext
        }
        addSubscriber(sink)
    }

    /// Add a subscriber with an explicit sink. Prefer ``subscribe()`` in most cases.
    @discardableResult
    public func addSubscriber(_ sink: RawStreamSink) -> UUID {
        sink.detach()

        let id = UUID()
        let encoded = lock.withLock { state -> Data? in
            state.subscribers[id] = sink
            return try? JSONEncoder().encode(state.value)
        }

        // Send current value immediately so the client doesn't start with stale state.
        if let encoded {
            sink.send(encoded)
        }

        // Auto-cleanup when the client disconnects or the channel is deallocated.
        sink.onInvalidation = { [weak self] in
            self?.removeSubscriber(id)
        }

        logger.debug("Subscriber added (\(id)), total: \(self.subscriberCount)")
        return id
    }

    /// Remove a subscriber by ID. The stream is finished on removal.
    public func removeSubscriber(_ id: UUID) {
        let sink = lock.withLock { state -> RawStreamSink? in
            state.subscribers.removeValue(forKey: id)
        }
        if let sink {
            sink.finish()
            logger.debug("Subscriber removed (\(id)), total: \(self.subscriberCount)")
        }
    }

    /// Number of active subscribers.
    public var subscriberCount: Int {
        lock.withLock { $0.subscribers.count }
    }
}
