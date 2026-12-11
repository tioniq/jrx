# Change Log

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-11

### Changed

- **Wire, breaking:** stream credits are acknowledged by count. The opener sends `$stream.ack {id, events}`, how
  many more events of the stream arrived (every event, folded into one acknowledgement per batch that arrived
  together), instead of `{id, bytes}`; `$stream.event` loses its `size`, and the binary event's flag byte is
  reserved. Both peers need this version.
- The acceptor keeps each event that went out until it is acknowledged, with its cost and when it went, so neither
  side measures anything on the wire: json-rpc batching, type mappers and decoding no longer matter. Lossless events
  wait while what is unacknowledged costs the window, as before.

### Added

- `StreamContext.inFlight`: `{events, bytes, oldestMs}`, how far behind the opener is.

### Fixed

- A stream event whose value carries bytes (`{ data: ArrayBuffer }`, sent as `$binary` frames) cost only its JSON,
  so such events were not paced by their size. An event's cost is worked out in one walk over its value: about its
  JSON length, with the bytes inside it counted as they are.
- Sending a JSON stream event no longer serializes its value a second time just to measure it.

## [0.3.0] - 2026-12-09

### Added

- Calls take a `timeout` besides the `signal`: `request`, contract and interface clients, stream methods, and the
  opening of a stream (not its life). A call not answered in time rejects with `RequestTimeoutException` from
  `@tioniq/json-rpc`. The `requestTimeout` option of json-rpc sets a default for every call.
- With json-rpc's `cancellation` option on both peers, a request that is aborted or times out is cancelled on the other
  side: the request handler's `context.signal` (and the incoming middleware's `call.signal`) aborts and the request is
  answered with `-32800` "Request cancelled".

### Changed

- An aborted call still rejects with the signal's reason, and json-rpc now forgets the request at once: the answer
  that arrives later is ignored instead of being matched to a request nobody waits for.
- `@tioniq/json-rpc` ^0.1.1 → ^0.2.0. 0.1.1 already closes a peer whose channel closes before it ever opened: `state`
  goes from `"connecting"` to `"closed"` and `onClose` fires, where it used to stay `"connecting"`.

## [0.2.0] - 2026-12-04

### Changed

- `@tioniq/json-rpc` 0.0.5 → 0.1.0. Requests, notifications, streams, handlers and `onGeneralError` behave as before;
  what changes comes from json-rpc itself:
  - `peer.rpc` is a json-rpc 0.1.0 peer: its `sendRequest` rejects with an `RpcException` instead of a plain error
    object, and a handler set with `peer.rpc.setRequestHandler` that returns `undefined` answers with `null`
  - the `checkIncomingVersion` option, taken from json-rpc's `PeerOptions`, now has an effect
  - code that imports `RpcException` or `ConnectionClosedException` from `@tioniq/json-rpc` needs json-rpc ^0.1.0
    as well, so that `instanceof` sees the classes jrx rejects with
- An error that answers no request (`sendError` without an id) is sent with `"id": null`, as JSON-RPC 2.0 requires.
  An error without the `id` member is still accepted.
- A custom `deserializer` reaches json-rpc as it is; its output is no longer rewritten for answers without a result,
  which json-rpc now settles with `null` by itself.

### Fixed

- A request answered with a malformed error object (for example `"error": "boom"`) rejects with an `RpcException`
  with code `-32603`, message "Invalid error object" and the original value as `data`. It used to never settle.
- A response or an error response to an unknown request id is no longer answered with an "Invalid request" error.
- A JSON notification or an error that the channel fails to send asynchronously, including stream acknowledgements
  and stream close notices, is reported to the logger instead of becoming an unhandled rejection.

### Dependencies

- `@tioniq/eventiq` ^1.4.0 → ^1.4.1.

## [0.1.0] - 2026-12-01

### Added

- `Peer` over a `@tioniq/json-rpc` peer and a binary channel: `Peer.fromWebSocket`, `Peer.fromDataChannel`,
  `Peer.fromDuplex`, `Peer.fromChannels` and `initPeer`; `state` as a `Variable`, `onClose`, `onGeneralError`,
  `close`, `dispose`
- Contracts as values: `contract`, `request`, `notification`, `stream`, `method`, `event`, `type`, with reserved
  names rejected by the types and at runtime
- Clients: `peer.client(contract)` (real properties), `peer.client<Interface>()` (a Proxy that never turns `then`,
  `toJSON`, `Object.prototype` members or symbols into requests), `peer.request`, `peer.notify`, `peer.openStream`;
  cancellation by `AbortSignal`
- Serving: `peer.expose(contract, implementation)` with `Implementation<typeof Contract>`, `peer.expose(object)`,
  `peer.handle`, `peer.handleStream`, `peer.onNotification`; handlers get `(params, context)`
- Streams: lazy event subscriptions, sticky events, binary and lossy events, methods, `state`, `alive`, `onClose`,
  `closed`, idempotent `close`; closed with code 1006 on disconnect; aborts during and after opening
- Backpressure: lossy events dropped over `lossyThreshold`, credit windows (`streamWindow`, `$stream.ack`) for
  lossless events
- Binary: binary notifications, bytes inside requests and results through `$binary` frames, binary stream events
- Middleware: `peer.use` for incoming calls and `peer.useOutgoing` for outgoing ones
- Type mappers: `date`, `function` (callbacks, released on close or with `releaseCallback`),
  `BufferMapper`, custom mappers through `setTypeMapper`
- Wire format tests against golden frames, and streams, callbacks and binary results through a forwarding relay
