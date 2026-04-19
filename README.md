# MassiveParts

A small Swift distributed-actor system that uses `NSXPCConnection` as its
transport. Built for inter-process communication on macOS between a daemon
and its CLI/IDE clients.

## What's in the box

- `MassiveActorSystem` — implementation of `DistributedActorSystem` with JSON
  envelope serialisation and a pluggable transport protocol.
- `XPCTransportClient` / `XPCListenerServer` — `NSXPCConnection` transport for
  talking across process boundaries on macOS, keyed off a Mach service name.
- `LoopbackTransport` — in-process transport, useful for tests or for a server
  to talk to its own actors without round-tripping through XPC.
- `StreamContext` / `StreamSink` — streaming helpers for pushing incremental
  results back to a caller (progress events, log lines, etc) over the same
  XPC connection.
- `ObservableState` — `@propertyWrapper` for exposing server-side state that
  clients can subscribe to as an `AsyncSequence`.
- A build-tool plugin that hashes the module's sources and emits
  `massivePartsProtocolVersion` — used to reject client/server mismatches
  at handshake time.

## Requirements

- macOS 26+, Apple Silicon
- Swift 6.3 toolchain

## Using it

```swift
dependencies: [
    .package(url: "https://github.com/massivetoys/parts.git", branch: "main"),
],
targets: [
    .target(
        name: "MyLib",
        dependencies: [
            .product(name: "MassiveParts", package: "parts"),
        ]
    ),
]
```

## Scope

MassiveParts is extracted from [Massive Kitchen](https://github.com/massivetoys/kitchen)
so it can evolve as its own library. It contains no project-specific code —
only transport, actor-system, and streaming primitives.

## License

MIT — see [LICENSE](LICENSE).
