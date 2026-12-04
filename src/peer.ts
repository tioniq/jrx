import {
  DisposableAction,
  DisposableStore,
  type Disposiq,
  type IDisposable,
} from "@tioniq/disposiq"
import {
  type EventObserver,
  EventSafeDispatcher,
  MutableVariable,
  type Variable,
} from "@tioniq/eventiq"
import * as rpc from "@tioniq/json-rpc"
import { BinaryReferences } from "./binary-references.ts"
import {
  type BinaryData,
  StreamEventFlags,
  decodeBinaryFrame,
  decodeBinaryReferencePayload,
  decodeStreamEventPayload,
  encodeBinaryFrame,
  encodeBinaryReference,
  encodeStreamEventHeader,
  isBinary,
  toBytes,
} from "./binary.ts"
import { CallbackMapper } from "./callbacks.ts"
import {
  type BinaryChannel,
  type ChannelCloseEvent,
  type DataChannelLike,
  type DuplexChannel,
  type TextChannel,
  type WebSocketLike,
  dataChannelChannel,
  splitDuplexChannel,
  webSocketChannel,
} from "./channel.ts"
import {
  Codec,
  DateMapper,
  type TypeMapper,
  isTypedValue,
  reservedTypeNames,
} from "./codec.ts"
import {
  type Contract,
  type StreamDef,
  assertContractName,
} from "./contract.ts"
import { StreamClosedError } from "./errors.ts"
import {
  type Call,
  type CallKind,
  type Middleware,
  type StreamInfo,
  runMiddleware,
} from "./middleware.ts"
import { CloseCodes, ErrorCodes, Methods } from "./protocol.ts"
import {
  ClientStream,
  createDefinedHandle,
  createDynamicHandle,
  isDeniedProperty,
} from "./stream-client.ts"
import { ServerStream } from "./stream-server.ts"
import type {
  CallContext,
  CallOptions,
  Client,
  Implementation,
  InterfaceClient,
  StreamHandle,
  StreamHandler,
  StreamImplementation,
} from "./types.ts"
import {
  type PromiseOrValue,
  abortReason,
  isPromise,
  noop,
  raceAbort,
  thenValue,
} from "./utils.ts"

export type PeerState = "connecting" | "open" | "closed"

export interface PeerOptions extends rpc.PeerOptions {
  /**
   * Lossy stream events are dropped while the channel's `bufferedAmount` is above this many bytes
   * @default 1048576
   */
  lossyThreshold?: number

  /**
   * The credit window, in bytes, this peer grants for lossless events of the streams it opens. The
   * acceptor stops sending once that many bytes are unacknowledged. `0` turns credits off
   * @default 1048576
   */
  streamWindow?: number
}

export type RequestHandler<P = unknown, R = unknown> = (
  params: P,
  context: CallContext,
) => PromiseOrValue<R>

interface StreamHandlerEntry {
  handler: StreamHandler<StreamDef>
  definition: StreamDef | undefined
}

interface NotificationEntry {
  dispatcher: EventSafeDispatcher<unknown>
  subscription: Disposiq
}

const megabyte = 1024 * 1024

/**
 * Stands in for an answer without a result (`"result": null` or no `result`), which
 * `@tioniq/json-rpc` would otherwise not accept as a response
 */
const emptyResult: object = Object.freeze({})

const silentLogger: rpc.Logger = {
  error: noop,
  warn: noop,
  info: noop,
  debug: noop,
}

/**
 * A typed RPC peer over a `@tioniq/json-rpc` peer and a binary channel.
 *
 * Messages are JSON-RPC 2.0: values inside params and results pass
 * through the type mappers (`date`, `function` and any registered with {@link setTypeMapper}),
 * binary notifications travel on the binary channel as `method\npayload`. On top of that a peer
 * opens and serves streams, and carries bytes inside requests and results on the binary channel.
 *
 * A peer lives for one connection: once the channel closes, it is closed for good
 */
export class Peer implements IDisposable {
  private readonly _rpc: rpc.Peer
  private readonly _text: TextChannel
  private readonly _binary: BinaryChannel | undefined
  private readonly _codec: Codec
  private readonly _callbacks: CallbackMapper
  private readonly _references: BinaryReferences
  private readonly _logger: rpc.Logger
  private readonly _state: MutableVariable<PeerState>
  private readonly _onClose = new EventSafeDispatcher<ChannelCloseEvent>()
  private readonly _onGeneralError = new EventSafeDispatcher<rpc.Error>()
  private readonly _notifications = new Map<string, NotificationEntry>()
  private readonly _incoming: Middleware[] = []
  private readonly _outgoing: Middleware[] = []
  private readonly _opened = new Map<number, ClientStream>()
  private readonly _accepted = new Map<number, ServerStream>()
  private readonly _streamHandlers = new Map<string, StreamHandlerEntry>()
  private readonly _abort = new AbortController()
  private readonly _disposables = new DisposableStore()
  private readonly _lossyThreshold: number
  private readonly _streamWindow: number
  private _inboxTail: Promise<void> | undefined
  private _closeEvent: ChannelCloseEvent | undefined
  private _closed = false
  private _streamIds = 0

  constructor(
    text: TextChannel,
    binary?: BinaryChannel,
    options?: PeerOptions,
  ) {
    this._text = text
    this._binary = binary
    this._logger = options?.logger ?? silentLogger
    this._lossyThreshold = options?.lossyThreshold ?? megabyte
    this._streamWindow = Math.max(0, options?.streamWindow ?? megabyte)
    this._state = new MutableVariable<PeerState>(
      text.isOpen === false ? "connecting" : "open",
    )
    this._references = new BinaryReferences((reference, data) =>
      this._sendFrame(Methods.binary, [encodeBinaryReference(reference), data]),
    )
    this._codec = new Codec({
      fallback: ["binary", this._references],
      onUnknownType: (type) =>
        this._logger.error("No type mapper found for type", type),
    })
    this._callbacks = new CallbackMapper(this, this._logger)
    this._codec.setMapper("function", this._callbacks)
    this._codec.setMapper("date", new DateMapper())

    const onChannelClose = text.onClose as
      | EventObserver<ChannelCloseEvent | undefined>
      | undefined
    this._disposables.add(
      onChannelClose?.subscribe((event) => {
        this._closeEvent = event ?? undefined
      }),
    )
    const deserializer = options?.deserializer ?? JSON.parse
    this._rpc = new rpc.Peer(text, {
      ...options,
      logger: this._logger,
      deserializer: (data) => thenValue(deserializer(data), markEmptyResults),
    })
    this._disposables.add(
      this._rpc.onClose.subscribe(() => this._handleClose()),
      text.onOpen?.subscribe(() => {
        if (!this._closed) {
          this._state.value = "open"
        }
      }),
      this._rpc.onGeneralError.subscribe((error) =>
        this._receiveGeneralError(error),
      ),
      binary?.onMessage.subscribe((frame) => this._receiveFrame(frame)),
      this._rpc.setRequestHandler(Methods.streamOpen, (raw) =>
        this._serve(raw, (envelope) => this._acceptStream(envelope)),
      ),
      this._rpc.setRequestHandler(Methods.streamMethod, (raw) =>
        this._serve(raw, (envelope) => this._serveStreamMethod(envelope)),
      ),
      this._rpc.setRequestHandler(Methods.streamClose, (raw) =>
        this._serve(raw, (envelope) => {
          this._accepted
            .get(envelope.id as number)
            ?.close(
              typeof envelope.code === "number"
                ? envelope.code
                : CloseCodes.normal,
              typeof envelope.reason === "string" ? envelope.reason : undefined,
              false,
            )
          return {}
        }),
      ),
    )
    this._listen(Methods.streamSubscribe, (envelope) =>
      this._accepted
        .get(envelope.id as number)
        ?.subscribe(envelope.event as string),
    )
    this._listen(Methods.streamUnsubscribe, (envelope) =>
      this._accepted
        .get(envelope.id as number)
        ?.unsubscribe(envelope.event as string),
    )
    this._listen(Methods.streamAck, (envelope) =>
      this._accepted
        .get(envelope.id as number)
        ?.acknowledge(envelope.bytes as number),
    )
    this._listen(Methods.streamClosed, (envelope) =>
      this._opened
        .get(envelope.id as number)
        ?._finish(
          typeof envelope.code === "number" ? envelope.code : CloseCodes.normal,
          typeof envelope.reason === "string" ? envelope.reason : undefined,
        ),
    )
    this._listen(Methods.streamEvent, (envelope) =>
      this._opened
        .get(envelope.id as number)
        ?._receiveEvent(
          envelope.event as string,
          envelope.data,
          typeof envelope.size === "number" ? envelope.size : 0,
        ),
    )
  }

  /**
   * A peer over a text channel and a binary channel, such as the two halves of one WebSocket
   */
  static fromChannels(
    channels: [TextChannel, BinaryChannel],
    options?: PeerOptions,
  ): Peer {
    return new Peer(channels[0], channels[1], options)
  }

  /**
   * A peer over one ordered channel that carries both text and binary messages
   */
  static fromDuplex(channel: DuplexChannel, options?: PeerOptions): Peer {
    const [text, binary] = splitDuplexChannel(channel)
    return new Peer(text, binary, options)
  }

  static fromWebSocket(socket: WebSocketLike, options?: PeerOptions): Peer {
    return Peer.fromDuplex(webSocketChannel(socket), options)
  }

  /**
   * A peer over an RTCDataChannel. The data channel must be ordered and reliable
   */
  static fromDataChannel(
    channel: DataChannelLike,
    options?: PeerOptions,
  ): Peer {
    return Peer.fromDuplex(dataChannelChannel(channel), options)
  }

  get id(): string {
    return this._rpc.id
  }

  get state(): Variable<PeerState> {
    return this._state
  }

  get closed(): boolean {
    return this._closed
  }

  /**
   * Fires once when the connection closes or the peer is disposed, with the channel's close code
   * and reason when it gave them
   */
  get onClose(): EventObserver<ChannelCloseEvent> {
    return this._onClose
  }

  /**
   * Errors the other side sent without a request id
   */
  get onGeneralError(): EventObserver<rpc.Error> {
    return this._onGeneralError
  }

  /**
   * The underlying JSON-RPC peer, for its tracer and ordinal
   */
  get rpc(): rpc.Peer {
    return this._rpc
  }

  /**
   * How many callbacks this peer has serialized and still listens for
   */
  get callbackCount(): number {
    return this._callbacks.size
  }

  /**
   * Registers a type mapper. Mappers are tried in registration order; registering a name again
   * replaces that mapper in place. `date` and `function` are registered by every peer
   */
  setTypeMapper(type: string, mapper: TypeMapper<unknown>): void {
    if (reservedTypeNames.includes(type)) {
      throw new TypeError(`"${type}" is a reserved type name`)
    }
    this._codec.setMapper(type, mapper)
  }

  /**
   * Stops listening for the callback's `func.<uuid>` notifications, for every time it was sent.
   * Returns how many registrations were released. All of them are released when the peer closes
   */
  releaseCallback(callback: (...args: never[]) => unknown): number {
    return this._callbacks.release(callback)
  }

  /**
   * Adds middleware around every incoming request, notification, stream open and stream method
   * call. Middleware runs in the order it was added
   */
  use(middleware: Middleware): Disposiq {
    return addTo(this._incoming, middleware)
  }

  /**
   * Adds middleware around every outgoing request, notification, stream open and stream method
   * call
   */
  useOutgoing(middleware: Middleware): Disposiq {
    return addTo(this._outgoing, middleware)
  }

  /**
   * Sends a request and resolves with its decoded result. Bytes as params travel on the binary
   * channel
   */
  request<R = unknown>(
    method: string,
    params?: unknown,
    options?: CallOptions,
  ): Promise<R> {
    const call = this._call(
      "outgoing",
      "request",
      method,
      params,
      options?.signal,
    )
    return this._runOutgoing(call, () =>
      this._sendRequest(call.method, call.params, call.signal),
    ) as Promise<R>
  }

  /**
   * Sends a notification. Bytes as params are sent as a binary notification
   */
  notify(method: string, params?: unknown): Promise<void> {
    const call = this._call(
      "outgoing",
      "notification",
      method,
      params,
      undefined,
    )
    return this._runOutgoing(call, () =>
      this._sendNotification(call.method, call.params),
    ).then(noop)
  }

  /**
   * Sends a binary notification: the method name, `\n`, then the bytes
   */
  sendBinary(method: string, data: BinaryData | Blob): Promise<void> {
    try {
      if (typeof Blob !== "undefined" && data instanceof Blob) {
        return data
          .arrayBuffer()
          .then((buffer) => this._sendFrame(method, [new Uint8Array(buffer)]))
      }
      return Promise.resolve(
        this._sendFrame(method, [toBytes(data as BinaryData)]),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }

  /**
   * Opens a stream by name. The handle's `on<Event>` members are events and its other members are
   * methods
   */
  openStream<S extends StreamDef = StreamDef>(
    name: string,
    params?: unknown,
    options?: CallOptions,
  ): Promise<StreamHandle<S>> {
    return this._openStream(
      name,
      params,
      options?.signal,
      undefined,
    ) as Promise<StreamHandle<S>>
  }

  /**
   * The notifications sent with `method`, JSON and binary alike; binary ones carry an
   * `ArrayBuffer`
   */
  onNotification(method: string): EventObserver<unknown>
  onNotification(method: string, listener: (params: unknown) => void): Disposiq
  onNotification(
    method: string,
    listener?: (params: unknown) => void,
  ): EventObserver<unknown> | Disposiq {
    let entry = this._notifications.get(method)
    if (entry === undefined) {
      entry = {
        dispatcher: new EventSafeDispatcher<unknown>(),
        subscription: this._rpc.onNotification(method).subscribe((raw) =>
          this._receive(
            () => this._decodeRoot(raw),
            (params) => this._deliverNotification(method, params),
          ),
        ),
      }
      this._notifications.set(method, entry)
    }
    return listener === undefined
      ? entry.dispatcher
      : entry.dispatcher.subscribe(listener)
  }

  /**
   * Binary notifications sent with `method`
   */
  onBinary(method: string): EventObserver<ArrayBuffer> {
    return this.onNotification(method)
      .where((params) => params instanceof ArrayBuffer)
      .map((params) => params as ArrayBuffer)
  }

  /**
   * Serves requests for `method`. The handler's result is the response; `undefined` answers with
   * `null`. Bytes as the result travel on the binary channel
   */
  handle<P = unknown, R = unknown>(
    method: string,
    handler: RequestHandler<P, R>,
  ): Disposiq {
    return this._rpc.setRequestHandler(method, (raw) =>
      this._serveRequest(method, raw, handler as RequestHandler),
    )
  }

  /**
   * Serves the stream `name`. The handler returns the stream's implementation: its methods and the
   * optional `subscribed`, `unsubscribed` and `dispose` hooks. Pass the stream's definition to get
   * its event options (sticky, binary, lossy) and to accept only its methods and events
   */
  handleStream<S extends StreamDef = StreamDef>(
    name: string,
    handler: StreamHandler<S>,
    definition?: S,
  ): Disposiq {
    assertContractName(name)
    const entry: StreamHandlerEntry = {
      handler: handler as unknown as StreamHandler<StreamDef>,
      definition,
    }
    this._streamHandlers.set(name, entry)
    return new DisposableAction(() => {
      if (this._streamHandlers.get(name) === entry) {
        this._streamHandlers.delete(name)
      }
    })
  }

  /**
   * Serves a contract with an implementation, usually a class instance: a handler per request, a
   * listener per notification and a stream handler per stream, all called with the instance as
   * `this`
   */
  expose<C extends Contract>(
    contract: C,
    implementation: Implementation<C>,
  ): Disposiq
  /**
   * Serves every method of an object as a request with the method's name. For a class instance,
   * the methods of its class (not of base classes); for a plain object, its own functions. Names
   * starting with `_` or `#` are skipped
   */
  expose(implementation: object): Disposiq
  expose(first: object, second?: object): Disposiq {
    const store = new DisposableStore()
    if (second === undefined) {
      const implementation = first as Record<string, unknown>
      for (const name of exposedMethodNames(implementation)) {
        const fn = implementation[name] as (...args: unknown[]) => unknown
        store.add(
          this.handle(name, (params, context) =>
            fn.call(implementation, params, context),
          ),
        )
      }
      return store
    }
    const contract = first as Contract
    const implementation = second as Record<string, unknown>
    const functionOf = (name: string) => {
      const fn = implementation[name]
      if (typeof fn !== "function") {
        throw new TypeError(`The implementation has no function "${name}"`)
      }
      return fn as (...args: unknown[]) => unknown
    }
    for (const name of Object.keys(contract.requests)) {
      const fn = functionOf(name)
      store.add(
        this.handle(name, (params, context) =>
          fn.call(implementation, params, context),
        ),
      )
    }
    for (const name of Object.keys(contract.notifications)) {
      const fn = functionOf(name)
      const context: CallContext = {
        peer: this,
        method: name,
        signal: this._abort.signal,
      }
      store.add(
        this.onNotification(name, (params) => {
          const result = fn.call(implementation, params, context)
          if (isPromise(result)) {
            result.catch((e) =>
              this._logError("Notification handler failed", e),
            )
          }
        }),
      )
    }
    for (const name of Object.keys(contract.streams)) {
      const fn = functionOf(name)
      store.add(
        this.handleStream(
          name,
          (params, stream, context) =>
            fn.call(implementation, params, stream, context) as PromiseOrValue<
              StreamImplementation<StreamDef>
            >,
          contract.streams[name],
        ),
      )
    }
    return store
  }

  /**
   * The client of a contract: a plain object with a function per request, notification and stream
   */
  client<C extends Contract>(contract: C): Client<C>
  /**
   * A client for an interface: every member is a request with the member's name. Members runtimes
   * and frameworks probe (`then`, `toJSON`, `toString`, symbols, ...) are `undefined`
   */
  client<T>(): InterfaceClient<T>
  client(contract?: Contract): unknown {
    if (contract === undefined) {
      const functions = new Map<string, unknown>()
      return new Proxy(
        {},
        {
          get: (_target, property) => {
            if (isDeniedProperty(property)) {
              return undefined
            }
            const method = property as string
            let fn = functions.get(method)
            if (fn === undefined) {
              fn = (params?: unknown, options?: CallOptions) =>
                this.request(method, params, options)
              functions.set(method, fn)
            }
            return fn
          },
          set: () => false,
        },
      )
    }
    const client: Record<string, unknown> = {}
    for (const name of Object.keys(contract.requests)) {
      client[name] = (params?: unknown, options?: CallOptions) =>
        this.request(name, params, options)
    }
    for (const name of Object.keys(contract.notifications)) {
      client[name] = (params?: unknown) => this.notify(name, params)
    }
    for (const name of Object.keys(contract.streams)) {
      const definition = contract.streams[name]
      client[name] = (params?: unknown, options?: CallOptions) =>
        this._openStream(name, params, options?.signal, definition)
    }
    return Object.freeze(client)
  }

  /**
   * Alias of {@link request}
   */
  sendRequest(method: string, params?: unknown): Promise<unknown> {
    return this.request(method, params)
  }

  /**
   * Alias of {@link notify}
   */
  sendNotification(method: string, params?: unknown): Promise<void> {
    return this.notify(method, params)
  }

  /**
   * Sends an error, answering the request `id` or, without one, as a general error
   */
  sendError(error: rpc.Error, id?: rpc.RequestId): Promise<void> {
    try {
      this._assertOpen()
      return Promise.resolve(
        thenValue(this._codec.encode(error.data), (data) => {
          this._rpc.sendError(withData(error, data), id)
        }),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }

  /**
   * Alias of {@link handle}: the handler gets the params only
   */
  setRequestHandler(
    method: string,
    listener: (params: unknown) => PromiseOrValue<unknown>,
  ): Disposiq {
    return this.handle(method, (params) => listener(params))
  }

  /**
   * Closes the channel. The peer closes when the channel reports it
   */
  close(code?: number, reason?: string): PromiseOrValue<void> {
    const close = this._text.close as
      | ((code?: number, reason?: string) => PromiseOrValue<void>)
      | undefined
    return close?.call(this._text, code, reason)
  }

  /**
   * Closes the peer without waiting for the channel: every stream closes with code 1006, pending
   * requests reject with `ConnectionClosedException`
   */
  dispose(): void {
    this._handleClose()
    this._rpc.dispose()
    this._disposables.dispose()
  }

  /** @internal */
  _logError(message: string, error: unknown): void {
    this._logger.error(message, error)
  }

  /** @internal */
  _isCongested(): boolean {
    const amounts = [this._binary?.bufferedAmount, this._text.bufferedAmount]
    for (const amount of amounts) {
      if (typeof amount === "number" && amount > this._lossyThreshold) {
        return true
      }
    }
    return false
  }

  /**
   * Sends a notification and only logs a failure
   *
   * @internal
   */
  _notifyQuietly(method: string, params: unknown): void {
    if (this._closed) {
      return
    }
    try {
      this._rpc.sendNotification(method, params)
    } catch (e) {
      this._logError(`Sending ${method} failed`, e)
    }
  }

  /** @internal */
  _dropNotification(method: string): void {
    const entry = this._notifications.get(method)
    if (entry === undefined || entry.dispatcher.hasSubscriptions) {
      return
    }
    entry.subscription.dispose()
    this._notifications.delete(method)
  }

  /**
   * Sends a jrx protocol request whose params and result are envelopes: the values inside them
   * pass through the type mappers at any depth
   *
   * @internal
   */
  _streamRequest(
    method: string,
    envelope: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<Record<string, unknown>> {
    try {
      this._assertOpen()
      return Promise.resolve(
        thenValue(this._codec.encode(envelope), (encoded) =>
          raceAbort(this._rpc.sendRequest(method, encoded), signal).then(
            (raw) =>
              raw === emptyResult || typeof raw !== "object" || raw === null
                ? {}
                : (this._codec.decode(raw) as PromiseOrValue<
                    Record<string, unknown>
                  >),
            (e) =>
              thenValue(this._remoteError(e), (error) => Promise.reject(error)),
          ),
        ),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }

  /** @internal */
  _streamCall(
    stream: ClientStream,
    method: string,
    params: unknown,
    signal: AbortSignal | undefined,
  ): Promise<unknown> {
    const call = this._call(
      "outgoing",
      "stream.method",
      method,
      params,
      signal,
      {
        id: stream.id,
        name: stream.name,
      },
    )
    return this._runOutgoing(call, () =>
      this._streamRequest(
        Methods.streamMethod,
        { id: stream.id, method: call.method, params: call.params },
        call.signal,
      ).then((envelope) => envelope.result),
    )
  }

  /** @internal */
  _streamFinished(stream: ClientStream): void {
    if (this._opened.get(stream.id) === stream) {
      this._opened.delete(stream.id)
    }
  }

  /** @internal */
  _streamAcceptedClosed(stream: ServerStream): void {
    if (this._accepted.get(stream.id) === stream) {
      this._accepted.delete(stream.id)
    }
  }

  /**
   * Sends one stream event: bytes as a binary `$stream.event` frame, anything else as a
   * `$stream.event` notification. `charge` is told the event's size when it counts against credits
   *
   * @internal
   */
  _sendStreamEvent(
    id: number,
    event: string,
    value: unknown,
    counted: boolean,
    charge: (size: number) => void,
  ): PromiseOrValue<void> {
    this._assertOpen()
    if (isBinary(value)) {
      const data = toBytes(value)
      const header = encodeStreamEventHeader(
        id,
        counted ? StreamEventFlags.counted : 0,
        event,
      )
      const sent = this._sendFrame(Methods.streamEvent, [header, data])
      if (counted) {
        charge(data.length)
      }
      return sent
    }
    return thenValue(
      this._codec.encode({ id, event, data: value }),
      (encoded) => {
        const envelope = encoded as Record<string, unknown>
        if (counted) {
          const size = JSON.stringify(envelope.data)?.length ?? 0
          envelope.size = size
          charge(size)
        }
        this._assertOpen()
        this._rpc.sendNotification(Methods.streamEvent, envelope)
      },
    )
  }

  private _assertOpen(): void {
    if (this._closed) {
      throw new rpc.ConnectionClosedException()
    }
  }

  private _call(
    direction: "incoming" | "outgoing",
    kind: CallKind,
    method: string,
    params: unknown,
    signal: AbortSignal | undefined,
    stream?: StreamInfo,
  ): Call {
    return { direction, kind, method, params, peer: this, signal, stream }
  }

  private _runOutgoing(
    call: Call,
    final: () => PromiseOrValue<unknown>,
  ): Promise<unknown> {
    return runMiddleware(this._outgoing.slice(), call, final)
  }

  private _runIncoming(
    call: Call,
    final: () => PromiseOrValue<unknown>,
  ): Promise<unknown> {
    return runMiddleware(this._incoming.slice(), call, final)
  }

  private _sendRequest(
    method: string,
    params: unknown,
    signal: AbortSignal | undefined,
  ): Promise<unknown> {
    try {
      signal?.throwIfAborted()
      this._assertOpen()
      return Promise.resolve(
        thenValue(this._encodeRoot(params), (encoded) => {
          signal?.throwIfAborted()
          return raceAbort(this._rpc.sendRequest(method, encoded), signal).then(
            (raw) => this._decodeResult(raw),
            (e) =>
              thenValue(this._remoteError(e), (error) => Promise.reject(error)),
          )
        }),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }

  private _sendNotification(method: string, params: unknown): Promise<void> {
    try {
      this._assertOpen()
      if (
        isBinary(params) ||
        (typeof Blob !== "undefined" && params instanceof Blob)
      ) {
        return this.sendBinary(method, params as BinaryData | Blob)
      }
      return Promise.resolve(
        thenValue(this._codec.encode(params), (encoded) => {
          this._rpc.sendNotification(method, encoded)
        }),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }

  private _sendFrame(
    method: string,
    parts: Uint8Array[],
  ): PromiseOrValue<void> {
    if (this._binary === undefined) {
      throw new Error("This peer has no binary channel")
    }
    this._assertOpen()
    return this._binary.send(encodeBinaryFrame(method, ...parts))
  }

  private _encodeRoot(value: unknown): PromiseOrValue<unknown> {
    if (isBinary(value)) {
      return {
        __jsrType: "binary",
        __jsrData: this._references.serialize(value),
      }
    }
    return this._codec.encode(value)
  }

  private _decodeRoot(value: unknown): PromiseOrValue<unknown> {
    if (isTypedValue(value) && value.__jsrType === "binary") {
      return this._references.deserialize(value.__jsrData as { ref?: unknown })
    }
    return this._codec.decode(value)
  }

  private _decodeResult(raw: unknown): PromiseOrValue<unknown> {
    if (raw === emptyResult) {
      return null
    }
    return this._decodeRoot(raw)
  }

  private _encodeResult(result: unknown): PromiseOrValue<unknown> {
    if (result === undefined) {
      return null
    }
    return this._encodeRoot(result)
  }

  /**
   * An error the other side answered with, as an `RpcException` with its data decoded
   */
  private _remoteError(error: unknown): PromiseOrValue<unknown> {
    if (
      !(error instanceof rpc.RpcException) &&
      (error instanceof Error || !rpc.isRpcError(error))
    ) {
      return error
    }
    const toException = (data: unknown) =>
      new rpc.RpcException(withData(error, data))
    try {
      const data = this._codec.decode(error.data)
      return isPromise(data)
        ? data.then(toException, () => toException(error.data))
        : toException(data)
    } catch {
      return toException(error.data)
    }
  }

  /**
   * The error a failed handler answers with: an RPC error as it is (data encoded), anything else as
   * `-32000` with the error's message
   */
  private _toRpcError(error: unknown): Promise<rpc.RpcException> {
    if (rpc.isRpcError(error)) {
      if (error.data === undefined) {
        return Promise.resolve(new rpc.RpcException(withData(error, undefined)))
      }
      return Promise.resolve(this._codec.encode(error.data)).then(
        (data) => new rpc.RpcException(withData(error, data)),
        () => new rpc.RpcException(withData(error, undefined)),
      )
    }
    const message =
      error instanceof Error
        ? error.message
        : error === undefined
          ? ""
          : String(error)
    return Promise.resolve(
      new rpc.RpcException({
        code: rpc.SERVER_ERROR,
        message: message || rpc.Errors.serverError.message,
      }),
    )
  }

  /**
   * Decodes incoming data and delivers it in the order the messages arrived, even when a type
   * mapper decodes asynchronously
   */
  private _receive<T>(
    decode: () => PromiseOrValue<T>,
    deliver: (value: T) => void,
    fail?: (error: unknown) => void,
  ): void {
    const onError = (e: unknown) => {
      if (fail !== undefined) {
        fail(e)
      } else {
        this._logError("Failed to decode a message", e)
      }
    }
    const run = (): Promise<void> | undefined => {
      let decoded: PromiseOrValue<T>
      try {
        decoded = decode()
      } catch (e) {
        onError(e)
        return undefined
      }
      if (!isPromise<T>(decoded)) {
        this._safely(() => deliver(decoded as T))
        return undefined
      }
      return decoded.then(
        (value) => this._safely(() => deliver(value)),
        onError,
      )
    }
    const tail = this._inboxTail
    if (tail === undefined) {
      const pending = run()
      if (pending !== undefined) {
        this._setInboxTail(pending)
      }
      return
    }
    this._setInboxTail(tail.then(run))
  }

  private _setInboxTail(tail: Promise<void>): void {
    this._inboxTail = tail
    tail.then(() => {
      if (this._inboxTail === tail) {
        this._inboxTail = undefined
      }
    })
  }

  private _safely(action: () => void): void {
    try {
      action()
    } catch (e) {
      this._logError("A message handler failed", e)
    }
  }

  private _listen(
    method: string,
    handler: (envelope: Record<string, unknown>) => void,
  ): void {
    this._disposables.add(
      this._rpc.onNotification(method).subscribe((raw) =>
        this._receive(
          () => this._codec.decode(raw),
          (envelope) => {
            if (typeof envelope === "object" && envelope !== null) {
              handler(envelope as Record<string, unknown>)
            }
          },
        ),
      ),
    )
  }

  private _serveRequest(
    method: string,
    raw: unknown,
    handler: RequestHandler,
  ): Promise<unknown> {
    return new Promise((resolve, reject) => {
      this._receive(
        () => this._decodeRoot(raw),
        (params) => {
          const call = this._call(
            "incoming",
            "request",
            method,
            params,
            this._abort.signal,
          )
          const context: CallContext = {
            peer: this,
            method,
            signal: this._abort.signal,
          }
          this._runIncoming(call, () => handler(call.params, context))
            .then((result) => this._encodeResult(result))
            .then(resolve, (e) => this._toRpcError(e).then(reject))
        },
        () => reject(new rpc.RpcException(rpc.Errors.invalidParams)),
      )
    })
  }

  /**
   * Serves a jrx protocol request: decodes the envelope, runs `serve` and encodes its envelope
   */
  private _serve(
    raw: unknown,
    serve: (envelope: Record<string, unknown>) => PromiseOrValue<object>,
  ): Promise<unknown> {
    return new Promise((resolve, reject) => {
      this._receive(
        () => this._codec.decode(raw),
        (envelope) => {
          if (typeof envelope !== "object" || envelope === null) {
            reject(new rpc.RpcException(rpc.Errors.invalidParams))
            return
          }
          let served: PromiseOrValue<object>
          try {
            served = serve(envelope as Record<string, unknown>)
          } catch (e) {
            this._toRpcError(e).then(reject)
            return
          }
          Promise.resolve(served)
            .then((result) => this._codec.encode(result))
            .then(resolve, (e) => this._toRpcError(e).then(reject))
        },
        () => reject(new rpc.RpcException(rpc.Errors.invalidParams)),
      )
    })
  }

  private _acceptStream(
    envelope: Record<string, unknown>,
  ): PromiseOrValue<object> {
    const { id, name, params, window } = envelope
    if (
      typeof id !== "number" ||
      !Number.isInteger(id) ||
      id <= 0 ||
      id > 0xffffffff ||
      typeof name !== "string"
    ) {
      throw new rpc.RpcException(rpc.Errors.invalidParams)
    }
    if (this._accepted.has(id)) {
      throw new rpc.RpcException({
        ...rpc.Errors.invalidRequest,
        data: { details: `Stream ${id} is already open` },
      })
    }
    const entry = this._streamHandlers.get(name)
    if (entry === undefined) {
      throw new rpc.RpcException(rpc.Errors.methodNotFound)
    }
    const stream = new ServerStream(
      this,
      id,
      name,
      typeof window === "number" && window > 0 ? window : 0,
      entry.definition,
    )
    this._accepted.set(id, stream)
    const call = this._call(
      "incoming",
      "stream.open",
      name,
      params,
      stream.signal,
      {
        id,
        name,
      },
    )
    return this._runIncoming(call, () =>
      entry.handler(call.params, stream.context, stream.callContext(name)),
    ).then(
      (implementation) => {
        if (
          typeof implementation !== "object" ||
          implementation === null ||
          !stream.attach(implementation as StreamImplementation<StreamDef>)
        ) {
          stream.close(CloseCodes.error, undefined, false)
          throw new rpc.RpcException({
            code: ErrorCodes.streamClosed,
            message: "Stream closed while opening",
          })
        }
        return {}
      },
      (e) => {
        stream.close(CloseCodes.error, undefined, false)
        throw e
      },
    )
  }

  private _serveStreamMethod(
    envelope: Record<string, unknown>,
  ): PromiseOrValue<object> {
    const { id, method, params } = envelope
    const stream = this._accepted.get(id as number)
    if (stream === undefined || !stream.isOpen) {
      throw new rpc.RpcException({
        code: ErrorCodes.streamClosed,
        message: "Stream closed",
      })
    }
    const fn = typeof method === "string" ? stream.method(method) : undefined
    if (fn === undefined) {
      throw new rpc.RpcException(rpc.Errors.methodNotFound)
    }
    const call = this._call(
      "incoming",
      "stream.method",
      method as string,
      params,
      stream.signal,
      { id: stream.id, name: stream.name },
    )
    return this._runIncoming(call, () =>
      fn(call.params, stream.callContext(method as string)),
    ).then((result) => ({ result }))
  }

  private _openStream(
    name: string,
    params: unknown,
    signal: AbortSignal | undefined,
    definition: StreamDef | undefined,
  ): Promise<unknown> {
    if (signal?.aborted) {
      return Promise.reject(abortReason(signal))
    }
    if (this._closed) {
      return Promise.reject(new rpc.ConnectionClosedException())
    }
    this._streamIds = this._streamIds >= 0xffffffff ? 1 : this._streamIds + 1
    const id = this._streamIds
    const stream = new ClientStream(this, id, name, this._streamWindow)
    this._opened.set(id, stream)
    const call = this._call("outgoing", "stream.open", name, params, signal, {
      id,
      name,
    })
    const opening = this._runOutgoing(call, () =>
      this._streamRequest(Methods.streamOpen, {
        id,
        name,
        params: call.params,
        window: this._streamWindow,
      }),
    )
    const abort = () => {
      if (stream.state.value !== "opening") {
        return
      }
      stream._abandon()
      this._streamRequest(Methods.streamClose, {
        id,
        code: CloseCodes.normal,
        reason: "aborted",
      }).catch(noop)
    }
    return raceAbort(opening, signal, abort).then(
      () => {
        if (stream.state.value !== "opening") {
          throw new StreamClosedError(CloseCodes.abnormal, "connection closed")
        }
        stream._open(signal)
        return definition === undefined
          ? createDynamicHandle(stream)
          : createDefinedHandle(stream, definition)
      },
      (e) => {
        stream._abandon()
        throw e
      },
    )
  }

  private _receiveFrame(frame: ArrayBufferLike): void {
    let decoded: ReturnType<typeof decodeBinaryFrame>
    try {
      decoded = decodeBinaryFrame(frame)
    } catch (e) {
      this._logError("Failed to read a binary frame", e)
      return
    }
    if (decoded === undefined) {
      this._logger.warn("Dropped a binary frame without a method name")
      return
    }
    const { method, payload } = decoded
    if (method === Methods.binary) {
      const reference = decodeBinaryReferencePayload(payload)
      if (reference !== undefined) {
        this._references.receive(reference.reference, reference.data)
      }
      return
    }
    if (method === Methods.streamEvent) {
      this._receive(
        () => decodeStreamEventPayload(payload),
        (event) => {
          if (event === undefined) {
            this._logger.warn("Dropped a malformed binary stream event")
            return
          }
          this._opened
            .get(event.streamId)
            ?._receiveEvent(
              event.event,
              event.data,
              event.flags & StreamEventFlags.counted
                ? event.data.byteLength
                : 0,
            )
        },
      )
      return
    }
    this._receive(
      () => payload,
      (data) => this._deliverNotification(method, data),
    )
  }

  private _deliverNotification(method: string, params: unknown): void {
    const entry = this._notifications.get(method)
    if (entry === undefined) {
      this._logger.debug("Unhandled notification", method)
      return
    }
    const dispatch = (value: unknown) =>
      entry.dispatcher.dispatch(value, (e) =>
        this._logError(`Listener for "${method}" failed`, e),
      )
    if (this._incoming.length === 0) {
      dispatch(params)
      return
    }
    const call = this._call(
      "incoming",
      "notification",
      method,
      params,
      this._abort.signal,
    )
    this._runIncoming(call, () => dispatch(call.params)).catch((e) =>
      this._logError(`Notification "${method}" failed`, e),
    )
  }

  private _receiveGeneralError(error: rpc.Error): void {
    this._receive(
      () => this._codec.decode(error.data),
      (data) =>
        this._onGeneralError.dispatch(withData(error, data), (e) =>
          this._logError("General error listener failed", e),
        ),
    )
  }

  private _handleClose(): void {
    if (this._closed) {
      return
    }
    this._closed = true
    this._state.value = "closed"
    this._abort.abort()
    for (const stream of Array.from(this._opened.values())) {
      stream._finish(CloseCodes.abnormal, "connection closed")
    }
    for (const stream of Array.from(this._accepted.values())) {
      stream.close(CloseCodes.abnormal, "connection closed", false)
    }
    this._callbacks.releaseAll()
    this._references.clear(new rpc.ConnectionClosedException())
    this._onClose.dispatch(this._closeEvent ?? {}, (e) =>
      this._logError("Close listener failed", e),
    )
  }
}

/**
 * Creates a peer from a text channel and a binary channel, with an optional id and logger
 */
export function initPeer(
  channels: [TextChannel, BinaryChannel],
  id?: string,
  logger?: rpc.Logger,
): Peer {
  return Peer.fromChannels(channels, { id, logger })
}

function addTo(list: Middleware[], middleware: Middleware): Disposiq {
  list.push(middleware)
  return new DisposableAction(() => {
    const index = list.indexOf(middleware)
    if (index !== -1) {
      list.splice(index, 1)
    }
  })
}

function withData(error: rpc.Error, data: unknown): rpc.Error {
  if (data === undefined) {
    return { code: error.code, message: error.message }
  }
  return { code: error.code, message: error.message, data }
}

function markEmptyResults(message: unknown): unknown {
  if (Array.isArray(message)) {
    for (const item of message) {
      markEmptyResult(item)
    }
  } else {
    markEmptyResult(message)
  }
  return message
}

function markEmptyResult(message: unknown): void {
  if (typeof message !== "object" || message === null) {
    return
  }
  const m = message as {
    id?: unknown
    error?: unknown
    method?: unknown
    result?: unknown
  }
  if (m.id == null || m.error != null || typeof m.method === "string") {
    return
  }
  if (m.result == null) {
    m.result = emptyResult
  }
}

function exposedMethodNames(target: object): string[] {
  const prototype = Object.getPrototypeOf(target)
  const source =
    prototype === null || prototype === Object.prototype ? target : prototype
  const names: string[] = []
  for (const name of Object.getOwnPropertyNames(source)) {
    if (
      name === "constructor" ||
      name.startsWith("_") ||
      name.startsWith("#")
    ) {
      continue
    }
    const descriptor = Object.getOwnPropertyDescriptor(source, name)
    if (
      descriptor === undefined ||
      descriptor.get !== undefined ||
      descriptor.set !== undefined ||
      typeof descriptor.value !== "function"
    ) {
      continue
    }
    names.push(name)
  }
  return names
}
