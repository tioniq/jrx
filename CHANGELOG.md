# Change Log

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
