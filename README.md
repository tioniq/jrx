# JRX: JSON-RPC eXtended

![npm version](https://img.shields.io/npm/v/@tioniq/jrx)
[![JSR](https://jsr.io/badges/@tioniq/jrx)](https://jsr.io/@tioniq/jrx)
[![npm bundle size](https://img.shields.io/bundlephobia/minzip/@tioniq/jrx)](https://bundlephobia.com/package/@tioniq/jrx)
![license](https://img.shields.io/npm/l/@tioniq/jrx)

A typed RPC peer on top of [`@tioniq/json-rpc`](https://github.com/tioniq/json-rpc). The same implementation runs on
both sides of a WebSocket, an RTCDataChannel or any channel that carries text and binary messages:

- **Typed requests and notifications** from a contract shared by both sides, or from an interface, or by name.
- **Streams**: handles with their own methods, events, lifecycle and close codes, closed on disconnect.
- **Binary messages**: binary notifications, bytes in requests and results, binary stream events, without Base64.
- **Type mappers**: dates, callbacks and your own types inside params and results.
- **Middleware** around every incoming and outgoing call: activity tracking, auth, error mapping, logging.
- **Backpressure**: lossy events dropped on a congested channel, credits for lossless ones.

The messages are plain JSON-RPC 2.0 from `@tioniq/json-rpc`, with typed values and binary frames described under
[Wire protocol](#wire-protocol). Requests, notifications and binary notifications are simple enough to implement on
another platform; streams and binary results are built from ordinary messages with their own method names.

Built on [`@tioniq/eventiq`](https://github.com/tioniq/eventiq) (events are `EventObserver`s, state is a `Variable`)
and [`@tioniq/disposiq`](https://github.com/tioniq/disposiq) (every registration returns a `Disposiq`).

## Installation

```bash
npm install @tioniq/jrx
```

## Quick start

A contract is a value: put it in a file both sides import or copy.

```typescript
import { contract, event, method, notification, request, stream, type } from "@tioniq/jrx"

export const DeviceApi = contract({
  requests: {
    button: request<{ name: "BACK" | "HOME" }, void>(),
    screenshot: request<void, ArrayBuffer>(),
  },
  notifications: {
    touch: notification<{ a: "down" | "move" | "up"; x: number; y: number }>(),
  },
  streams: {
    startVideoStream: stream({
      params: type<{ maxSize: number }>(),
      methods: {
        start: method<void, { started: boolean }>(),
        setBitRate: method<{ bitRate: number }, void>(),
      },
      events: {
        config: event<{ width: number; height: number }>({ sticky: true }),
        frame: event<ArrayBuffer>({ binary: true, lossy: true }),
      },
    }),
  },
})
```

The serving side implements it, usually with a class:

```typescript
import { type CallContext, type Implementation, Peer, type StreamContext } from "@tioniq/jrx"

class Device implements Implementation<typeof DeviceApi> {
  async button({ name }: { name: "BACK" | "HOME" }, context: CallContext) {
    await adb.key(name, context.signal)
  }

  async screenshot() {
    return await adb.screencap() // an ArrayBuffer travels on the binary channel
  }

  touch(event: { a: "down" | "move" | "up"; x: number; y: number }) {
    adb.touch(event)
  }

  startVideoStream({ maxSize }: { maxSize: number }, video: StreamContext<typeof DeviceApi.streams.startVideoStream>) {
    const encoder = new Encoder(maxSize)
    encoder.onConfig = (config) => video.emit("config", config)
    encoder.onFrame = (frame) => video.emit("frame", frame)
    return {
      start: async () => ({ started: await encoder.start() }),
      setBitRate: ({ bitRate }: { bitRate: number }) => encoder.setBitRate(bitRate),
      dispose: () => encoder.stop(), // called once, whatever closed the stream
    }
  }
}

const peer = Peer.fromWebSocket(socket)
peer.expose(DeviceApi, new Device())
```

The calling side gets a plain object with a function per request, notification and stream:

```typescript
const peer = Peer.fromWebSocket(socket)
const device = peer.client(DeviceApi)

await device.button({ name: "HOME" })
device.touch({ a: "down", x: 10, y: 20 })
const png = await device.screenshot(undefined, { signal: AbortSignal.timeout(10_000) })

const video = await device.startVideoStream({ maxSize: 1280 }, { signal })
video.onConfig.subscribe((config) => decoder.configure(config))
video.onFrame.subscribe((frame) => decoder.decode(frame))
await video.start()
video.onClose.subscribe(({ code, reason }) => console.info("video closed", code, reason))
video.close()
```

## Peer

```typescript
Peer.fromWebSocket(socket, options?)       // a browser WebSocket or a `ws` socket in Node.js
Peer.fromDataChannel(channel, options?)    // an ordered, reliable RTCDataChannel
Peer.fromDuplex(channel, options?)         // any channel of strings and ArrayBuffers
Peer.fromChannels([text, binary], options?) // separate text and binary channels
new Peer(text, binary?, options?)
initPeer([text, binary], id?, logger?)     // fromChannels with an id and a logger
```

One duplex channel keeps text and binary messages in order: a binary frame sent before a JSON message arrives before
it. The adapters set `binaryType` to `"arraybuffer"`.

| Member | |
|---|---|
| `state` | `Variable<"connecting" \| "open" \| "closed">` |
| `onClose` | `EventObserver<{ code?, reason? }>`, once, with the channel's close code when it gives one |
| `close(code?, reason?)` | closes the channel |
| `dispose()` | closes the peer at once: streams close with 1006, pending requests reject |
| `onGeneralError` | errors the other side sent without a request id |
| `id`, `rpc` | the peer id, the underlying `@tioniq/json-rpc` peer |

A peer lives for one connection. When the channel closes, every pending request rejects with
`ConnectionClosedException`, every stream closes with code 1006, every callback registration is released, and the
signals of running handlers abort.

Options (besides every `@tioniq/json-rpc` `PeerOptions`, such as `id`, `logger`, `includeVersion`):

| Option | Default | |
|---|---|---|
| `lossyThreshold` | 1 MiB | lossy events are dropped while the channel's `bufferedAmount` is above it |
| `streamWindow` | 1 MiB | the credit window this peer grants for streams it opens; `0` turns credits off |

### WebSocket

```typescript
// Browser
const socket = new WebSocket(url)
const peer = Peer.fromWebSocket(socket)
await new Promise<void>((resolve) => peer.state.subscribe((s) => s === "open" && resolve()))

// Node.js with ws
wss.on("connection", (socket) => {
  const peer = Peer.fromWebSocket(socket)
  peer.expose(DeviceApi, new Device())
})
```

### RTCDataChannel

```typescript
const control = connection.createDataChannel("control", { ordered: true })
const peer = Peer.fromDataChannel(control)
```

Use one ordered, reliable data channel for the RPC. Media belongs on its own track: a stream handle can control it
(`start`, `setBitRate`) while the frames go over RTP.

## Contracts

`contract({ requests, notifications, streams })` takes `request<P, R>()`, `notification<P>()` and
`stream({ params: type<P>(), methods: { x: method<P, R>() }, events: { y: event<T>(options) } })`. The types exist
only for TypeScript; the names exist at runtime, so a client has real properties and a server serves only what the
contract declares.

Names are checked when the contract is built and by the types:

- a stream method cannot be named `state`, `alive`, `onClose`, `closed`, `close`, `dispose`, `then`, `subscribed` or
  `unsubscribed`, cannot start with `_`, and cannot read as an event (`onX`);
- an event name is camelCase and cannot be `close`;
- a request, notification or stream cannot be named `then`, cannot start with `$`, `rpc.` or `func.`, and a name
  appears once across the three groups.

Event options: `sticky` (the acceptor keeps the last value and replays it to each new subscriber), `binary` (the
value is bytes, sent as a binary frame; declare it as `event<ArrayBuffer>({ binary: true })`), `lossy` (dropped
when the channel is congested, no credits).

## Calling

Three ways, from the most typed to the least:

```typescript
// 1. A contract client: a frozen object with real properties
const device = peer.client(DeviceApi)
await device.button({ name: "BACK" }, { signal })

// 2. An interface client: a Proxy, every member is a request
interface DeviceSessionRpc {
  tap(params: { x: number; y: number }): Promise<void>
}
const session = peer.client<DeviceSessionRpc>()
await session.tap({ x: 1, y: 2 })

// 3. By name
await peer.request("tap", { x: 1, y: 2 }, { signal })
await peer.notify("touch", { a: "up", x: 1, y: 2 })
const logcat = await peer.openStream("logcat", { level: "W" }, { signal })
```

The interface client never turns what runtimes and tools probe into requests: `then`, `catch`, `finally`, `toJSON`,
`inspect`, `$$typeof`, `asymmetricMatch`, every `Object.prototype` member and every symbol read as `undefined`, so
the client can be awaited, logged, compared in tests and serialized.

Every call takes `{ signal, timeout }`. An aborted call rejects with the signal's reason. A call not answered within
`timeout` milliseconds rejects with `RequestTimeoutException` from `@tioniq/json-rpc`; for a stream, `timeout` limits
the opening only. There is no default timeout unless the peer is created with `requestTimeout`; `timeout: Infinity`
disables it for one call. The answer to a call given up on is ignored.

```typescript
await peer.request("tap", { x: 1, y: 2 }, { signal, timeout: 5000 })
```

JSON-RPC has no cancel message, so by default the other side finishes the call. Create both peers with
`cancellation: true` and the side that gives up also sends `$/cancelRequest`: the other side aborts the request
handler's `context.signal` and answers `-32800` "Request cancelled".

A failed call rejects with an `RpcException` (`code`, `message`, `data`, decoded with the type mappers). A request
nobody serves rejects with `-32601`.

A notification is not confirmed: when the channel fails to send a JSON notification asynchronously, the failure goes
to the logger and `notify` still resolves.

## Serving

```typescript
// 1. A contract and its implementation; methods are called with the instance as `this`
peer.expose(DeviceApi, new Device())

// 2. Every method of an object, without a contract: for a class instance, the methods of its class (not of base
//    classes); for a plain object, its own functions; names starting with `_` are skipped
peer.expose(new DeviceSession())

// 3. By name
peer.handle("tap", async (params, context) => { /* ... */ })
peer.handleStream("logcat", (params, stream, context) => ({ /* methods and hooks */ }), LogcatStream)
peer.onNotification("touch").subscribe((params) => { /* ... */ })
```

Every handler gets `(params, context)`: `context.peer`, `context.method` and `context.signal`, which aborts when the
peer closes (for stream handlers and stream methods, also when the stream closes; for requests, also when the other
side cancels them, with the `cancellation` option). Each registration returns a `Disposiq` that removes it.

The handler's result is the response; a handler that returns nothing answers with `null`. A handler that throws an
RPC error (`{ code, message, data? }`, such as `RpcException`) answers with it; anything else answers with `-32000`
and the error's message. Use middleware to change that.

## Streams

```typescript
const video = await device.startVideoStream({ maxSize: 1280 }, { signal })
```

The handle has the stream's methods (`await video.start()`), one `EventObserver` per event (`video.onFrame`), and:

| Member | |
|---|---|
| `state` | `Variable<"opening" \| "open" \| "closing" \| "closed">` |
| `alive` | `state` is `"open"` |
| `onClose` | `EventObserver<{ code, reason? }>`, once |
| `closed` | a `Promise` of the close event; never rejects |
| `close(code = 1000, reason?)` | closes the stream; idempotent |
| `dispose()` | `close()` |

Subscriptions are lazy. The first subscriber of an event subscribes the stream to it on the other side, the last
unsubscribe ends that subscription. The serving side emits only what someone listens to; `emit` resolves `false`
for an event nobody subscribed to.

How a stream closes:

| | Code | The serving side |
|---|---|---|
| `close(code, reason)` | the given code (1000) | disposes the implementation, then confirms |
| the serving side calls `stream.close(code, reason)` | its code (1000) | |
| the open's signal aborts after the stream opened | 1000, `"aborted"` | disposes the implementation |
| the connection closes | 1006, `"connection closed"` | disposes every implementation |

A closed stream releases its subscriptions without sending unsubscribes, and method calls in flight reject with
`StreamClosedError`. An open aborted before the answer rejects at once with the signal's reason; the serving side is
told and disposes the implementation when its handler returns. An open whose handler fails rejects and leaves
nothing behind.

The serving side gets a `StreamContext` and returns the implementation:

```typescript
peer.handleStream("logcat", ({ level }, stream, context) => {
  const process = spawnLogcat(level)
  process.onLine = (line) => stream.emit("line", line) // resolves when sent, after credit if needed
  return {
    clear: () => process.clear(),
    subscribed: (event) => console.debug("subscribed to", event),
    unsubscribed: (event) => console.debug("unsubscribed from", event),
    dispose: () => process.kill(),
  }
}, LogcatStream)
```

`StreamContext` has `id`, `name`, `signal`, `closed`, `emit(event, value)`, `isSubscribed(event)`, `inFlight`
(see [Backpressure](#backpressure)) and `close(code?, reason?)`. Sticky events are cached on every `emit` and replayed to each new subscription before the
`subscribed` hook runs.

Without a contract, `peer.openStream(name)` returns a handle where any `on<Event>` member is an event and any other
member a method; pass the stream's definition to `handleStream` to get event options and accept only declared methods
and events.

## Binary

```typescript
// Binary notifications: the frame `method\npayload`
await peer.notify("video", frame)               // ArrayBuffer, any typed array, Buffer, DataView or Blob
peer.onNotification("video").subscribe(...)     // JSON and binary notifications of the method
peer.onBinary("video").subscribe((buffer) => ...)

// Bytes in a request or a result, at the top or anywhere inside
const png: ArrayBuffer = await peer.request("screenshot", {})
await peer.request("upload", { name: "a.apk", data: bytes })

// Binary stream events
event<ArrayBuffer>({ binary: true })
```

Bytes in a request or result travel as a `$binary` frame sent just before the JSON message, which carries
`{"__jsrType":"binary","__jsrData":{"ref":n}}` in their place. The receiver matches them up in either order.
A peer without a binary channel refuses binary values.

## Backpressure

- **Lossy events** (`lossy: true`) are dropped, and `emit` resolves `false`, while the channel's `bufferedAmount`
  is above `lossyThreshold`. Channel adapters that know the amount report it (WebSocket and RTCDataChannel do).
- **Credits.** The opener acknowledges how many events of a stream reached it: every event, listened to or not,
  counted in arrival order and folded into one `$stream.ack` per batch that arrived together. Nothing is measured
  on the wire or sent with an event. The acceptor keeps each event that went out until it is acknowledged, with
  its cost and when it went: a binary event costs its bytes; any other about the length of its JSON, worked out in
  one walk over the value without serializing it, with the bytes inside it (sent as `$binary` frames) counted as
  they are, so `{ key: true, data: ArrayBuffer }` is paced by its bytes too.
- **Lossless events** wait, in order, while what went out unacknowledged costs the opener's window (`streamWindow`).
- `context.inFlight` tells the acceptor how far behind the opener is: `{events, bytes, oldestMs}`, the events not
  acknowledged yet, their cost, and how long the oldest has waited. A video stream can use it to skip to the next
  keyframe or lower its bit rate. With a window of `0` nothing is acknowledged and `inFlight` stays zero.

## Middleware

```typescript
// Activity tracking
peer.use((call, next) => {
  if (call.kind === "request" || call.kind === "notification") activity.touch(call.method)
  return next()
})

// Auth: refuse without running the handler
peer.use((call, next) => {
  if (!session.authorized && call.method !== "auth") {
    throw new RpcException({ code: 401, message: "Unauthorized" })
  }
  return next()
})

// Error mapping
peer.use(async (call, next) => {
  try {
    return await next()
  } catch (e) {
    throw toProblem(e)
  }
})

// Logging with timing
peer.use(async (call, next) => {
  const started = performance.now()
  try {
    return await next()
  } finally {
    log.debug(`${call.kind} ${call.method} ${Math.round(performance.now() - started)} ms`)
  }
})

// Outgoing calls, e.g. breadcrumbs of every request this side sends
peer.useOutgoing(async (call, next) => {
  const result = await next()
  breadcrumb(`${call.method} ok`)
  return result
})
```

A middleware is `(call, next) => result`. `call` has `direction`, `kind` (`"request"`, `"notification"`,
`"stream.open"` or `"stream.method"`), `method`, `params` (decoded; replace them before `next()` to change them),
`peer`, `signal` and, for stream calls, `stream: { id, name }`. Return without calling `next` to answer the call
yourself; throw to fail it. The result of a notification is ignored. Middleware runs in the order added, each around
the rest, and every `use` returns a `Disposiq`.

Why this shape: per-method interceptors need a registration per method and cannot see notifications or streams,
and outgoing-only hooks cannot authorize anything. One Koa-style chain over every incoming call covers all four uses with
one concept: activity reads `call.method`, auth throws or answers without `next`, error mapping wraps `next` in a
`try`, logging times it, and a per-method interceptor is an `if`. Outgoing calls get the same shape on a separate
list, so a guard written for incoming calls never runs on the calls this side makes. Stream bookkeeping
(`subscribe`, `unsubscribe`, `ack`, `close`) and notifications nobody listens to are not passed through middleware.

## Type mappers

Values inside params and results pass through type mappers: a mapped value is written as
`{"__jsrType": <type>, "__jsrData": <data>}`. Every peer has `date` (milliseconds since the epoch) and `function`.

```typescript
peer.setTypeMapper("file", {
  canSerialize: (value): value is File => value instanceof File,
  serialize: async (file) => ({ uuid: await upload(file), name: file.name }),
  deserialize: async ({ uuid, name }) => await download(uuid, name),
})

peer.setTypeMapper("buffer", new BufferMapper()) // Base64 bytes, as most JSON serializers write byte arrays
```

Mappers are tried in registration order; `binary`, `error`, `request`, `response`, `notification`, `id`, `method`
and `func` are reserved names. The root value of params or a result is never mapped and a root array is not walked;
inside a stream message every value is. Encoding does not change the object you pass. Mappers may be asynchronous; messages are still delivered in
the order they arrived.

**Callbacks.** A function inside params becomes `{uuid, argumentCount, functionName, paramName}`, and the other side
calls it by sending the notification `func.<uuid>`. Each serialized function keeps a listener until
`peer.releaseCallback(fn)` is called or the peer closes;
`peer.callbackCount` tells how many are registered. Calling a received callback after the connection closed does
nothing. Prefer streams for anything that lives longer than one call.

## Wire protocol

Requests, responses and notifications are JSON-RPC 2.0; the `jsonrpc` member is optional on receipt. A binary
notification is one binary message: the method name in UTF-8, one `0x0A` byte, then the payload. Streams and binary
values use these methods; a peer that does not know them answers their requests with `-32601`, and a relay that
forwards by method name passes them through:

| Method | Kind | Direction | Params |
|---|---|---|---|
| `$stream.open` | request | opener → acceptor | `{id, name, params, window}`, answered with `{}` |
| `$stream.method` | request | opener → acceptor | `{id, method, params}`, answered with `{result}` |
| `$stream.close` | request | opener → acceptor | `{id, code, reason?}`, answered with `{}` |
| `$stream.subscribe` | notification | opener → acceptor | `{id, event}` |
| `$stream.unsubscribe` | notification | opener → acceptor | `{id, event}` |
| `$stream.ack` | notification | opener → acceptor | `{id, events}`: how many more events of the stream arrived |
| `$stream.event` | notification | acceptor → opener | `{id, event, data}` |
| `$stream.closed` | notification | acceptor → opener | `{id, code, reason?}` |
| `$stream.event` | binary frame | acceptor → opener | `[u32 id][u8 flags][u8 name length][event name][data]` |
| `$binary` | binary frame | either | `[u32 reference][data]` |

Stream ids are numbered by the opener from 1; each side's streams are separate, so both sides may open stream 1.
Integers are big-endian; the flags byte of a binary event is reserved (0). Error codes: `-32601` for an
unknown stream or method, `-32602` for params that do not decode, `-32010` for a closed or unknown stream id.

A void answer is `"result": null`; an answer without `result` is accepted too. An error that answers no request is
sent with `"id": null`; one without `id` is accepted too.

## License

[MIT](LICENSE)
