import { IDisposable, Disposiq } from '@tioniq/disposiq';
import { EventObserver, Variable } from '@tioniq/eventiq';
import * as rpc from '@tioniq/json-rpc';
import { Channel, Logger } from '@tioniq/json-rpc';

type BinaryData = ArrayBufferLike | ArrayBufferView;
declare function isBinary(value: unknown): value is BinaryData;
/**
 * A binary frame: the method name in UTF-8, one `0x0A` byte, then the payload unchanged
 */
declare function encodeBinaryFrame(method: string, ...parts: Uint8Array[]): ArrayBuffer;
/**
 * Splits a binary frame at its first `0x0A`. Returns `undefined` for a frame without one
 */
declare function decodeBinaryFrame(frame: ArrayBufferLike): {
    method: string;
    payload: ArrayBuffer;
} | undefined;

type PromiseOrValue<T> = Promise<T> | T;

interface ChannelCloseEvent {
    readonly code?: number;
    readonly reason?: string;
}
/**
 * Bytes waiting in the transport's send buffer. Lossy stream events are dropped while it is over
 * the peer's `lossyThreshold`
 */
interface Buffered {
    readonly bufferedAmount?: number;
}
type TextChannel = Channel<string> & Buffered;
type BinaryChannel = Channel<ArrayBufferLike> & Buffered;
/**
 * One ordered channel carrying text and binary messages, such as a WebSocket or an RTCDataChannel.
 * Text and binary messages keep their relative order
 */
interface DuplexChannel extends Buffered {
    readonly onMessage: EventObserver<string | ArrayBufferLike>;
    readonly onClose?: EventObserver<ChannelCloseEvent | undefined>;
    readonly onOpen?: EventObserver;
    readonly isOpen?: boolean;
    send(message: string | ArrayBufferLike): PromiseOrValue<void>;
    close?(code?: number, reason?: string): PromiseOrValue<void>;
}
/**
 * Splits one duplex channel into the text and binary channels a peer takes
 */
declare function splitDuplexChannel(channel: DuplexChannel): [TextChannel, BinaryChannel];
/**
 * The parts of a browser `WebSocket`, or of a `ws` WebSocket in Node.js, that jrx uses
 */
interface WebSocketLike {
    binaryType: string;
    readonly readyState: number;
    readonly bufferedAmount?: number;
    send(data: string | ArrayBufferLike): void;
    close(code?: number, reason?: string): void;
    addEventListener(type: "message" | "close" | "open" | "error", listener: (event: any) => void): void;
}
/**
 * The parts of an `RTCDataChannel` that jrx uses
 */
interface DataChannelLike {
    binaryType: string;
    readonly readyState: string;
    readonly bufferedAmount?: number;
    send(data: string | ArrayBuffer): void;
    close(): void;
    addEventListener(type: "message" | "close" | "open" | "error", listener: (event: any) => void): void;
}
/**
 * Adapts a WebSocket to a duplex channel. Sets `binaryType` to `arraybuffer`
 */
declare function webSocketChannel(socket: WebSocketLike): DuplexChannel;
/**
 * Adapts an ordered RTCDataChannel to a duplex channel. Sets `binaryType` to `arraybuffer`
 */
declare function dataChannelChannel(channel: DataChannelLike): DuplexChannel;

/**
 * Turns values of one type into JSON-safe data and back. A mapped value is written as
 * `{"__jsrType": name, "__jsrData": data}`
 */
interface TypeMapper<T = unknown> {
    canSerialize(value: unknown): value is T;
    /**
     * @param value the value to serialize
     * @param key the property name or array index the value was found under
     */
    serialize(value: T, key?: string): PromiseOrValue<unknown>;
    deserialize(value: any): PromiseOrValue<T>;
}
/**
 * The wire form of a mapped value: `{"__jsrType": <type>, "__jsrData": <data>}`
 */
interface TypedValue {
    __jsrType: string;
    __jsrData?: unknown;
}
/**
 * Type names a mapper cannot be registered under: they are taken by the message format and by jrx itself
 */
declare const reservedTypeNames: readonly string[];
declare function isTypedValue(value: unknown): value is TypedValue;
/**
 * Applies the type mappers to the values inside a message:
 * - the root value itself is never mapped, and a root array is not walked;
 * - inside objects, arrays are walked but never mapped themselves;
 * - mappers are tried in registration order, then the fallback;
 * - serializers run one after another once the whole value has been walked.
 *
 * {@link encode} does not change the value it is given: objects that hold a mapped value
 * are copied, everything else is shared.
 */
declare class Codec {
    private readonly _mappers;
    private readonly _fallback;
    private readonly _onUnknownType;
    constructor(options?: {
        fallback?: [string, TypeMapper];
        onUnknownType?: (type: string) => void;
    });
    setMapper(type: string, mapper: TypeMapper): void;
    getMapper(type: string): TypeMapper | undefined;
    encode(value: unknown): PromiseOrValue<unknown>;
    /**
     * Replaces the mapped values inside `value` in place. `value` must be freshly parsed data
     */
    decode<T>(value: T): PromiseOrValue<T>;
    private _decodeObject;
    private _decodeArray;
    private _decodeAny;
    private _decodeTyped;
}
declare class DateMapper implements TypeMapper<Date> {
    canSerialize(value: unknown): value is Date;
    serialize(value: Date): number;
    deserialize(value: unknown): Date;
}
/**
 * Bytes as standard Base64 with padding, under the type name `buffer`, the way most JSON serializers
 * write byte arrays. Register it with `peer.setTypeMapper("buffer", new BufferMapper())`. Decodes to a
 * `Uint8Array`
 */
declare class BufferMapper implements TypeMapper<Uint8Array> {
    canSerialize(value: unknown): value is Uint8Array;
    serialize(value: Uint8Array): string;
    deserialize(value: unknown): Uint8Array;
}

declare const types: unique symbol;
/**
 * A type carried by a contract: it exists only for TypeScript
 */
interface TypeDef<T> {
    readonly kind: "type";
    readonly [types]?: T;
}
interface RequestDef<P = unknown, R = unknown> {
    readonly kind: "request";
    readonly [types]?: {
        params: P;
        result: R;
    };
}
interface NotificationDef<P = unknown> {
    readonly kind: "notification";
    readonly [types]?: {
        params: P;
    };
}
interface MethodDef<P = unknown, R = unknown> {
    readonly kind: "method";
    readonly [types]?: {
        params: P;
        result: R;
    };
}
interface EventOptions {
    /**
     * The acceptor keeps the last value and sends it to every new subscriber
     */
    readonly sticky?: boolean;
    /**
     * The value is bytes and travels as a binary frame
     */
    readonly binary?: boolean;
    /**
     * The value may be dropped when the channel is congested; it does not use stream credits
     */
    readonly lossy?: boolean;
}
interface EventDef<T = unknown> {
    readonly kind: "event";
    readonly options: Required<EventOptions>;
    readonly [types]?: {
        value: T;
    };
}
interface StreamDef<P = unknown, M extends Record<string, MethodDef<unknown, unknown>> = Record<string, MethodDef<unknown, unknown>>, E extends Record<string, EventDef<unknown>> = Record<string, EventDef<unknown>>> {
    readonly kind: "stream";
    readonly methods: M;
    readonly events: E;
    readonly [types]?: {
        params: P;
    };
}
interface Contract<Rq extends Record<string, RequestDef<unknown, unknown>> = Record<string, RequestDef<unknown, unknown>>, N extends Record<string, NotificationDef<unknown>> = Record<string, NotificationDef<unknown>>, S extends Record<string, StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, Record<string, EventDef<unknown>>>> = Record<string, StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, Record<string, EventDef<unknown>>>>> {
    readonly kind: "contract";
    readonly requests: Rq;
    readonly notifications: N;
    readonly streams: S;
}
type ParamsOf<T> = T extends {
    readonly [types]?: {
        params: infer P;
    };
} ? P : never;
type ResultOf<T> = T extends {
    readonly [types]?: {
        result: infer R;
    };
} ? R : never;
type EventValue<T> = T extends {
    readonly [types]?: {
        value: infer V;
    };
} ? V : never;
/**
 * Members every stream handle has; a stream method cannot take these names
 */
declare const reservedStreamMembers: readonly [
    "state",
    "alive",
    "onClose",
    "closed",
    "close",
    "dispose",
    "then"
];
/**
 * Names of the optional hooks of a stream implementation; a stream method cannot take these names
 */
declare const streamImplementationHooks: readonly [
    "subscribed",
    "unsubscribed",
    "dispose"
];
type ReservedStreamMember = (typeof reservedStreamMembers)[number] | (typeof streamImplementationHooks)[number];
type InvalidName = `${string}${"-" | "_" | " " | "."}${string}`;
type InvalidMethodName<K> = K extends ReservedStreamMember ? true : K extends `on${infer Rest}` ? Rest extends "" ? false : Rest extends Capitalize<Rest> ? true : false : false;
/**
 * Maps every stream method with a reserved name, or a name that reads as an event (`onX`), to `never`
 */
type ValidateMethods<M> = {
    [K in keyof M]: InvalidMethodName<K> extends true ? never : M[K];
};
/**
 * Maps every event that is not camelCase, or is named `close`, to `never`
 */
type ValidateEvents<E> = {
    [K in keyof E]: K extends "close" ? never : K extends string ? K extends Uncapitalize<K> ? K extends InvalidName ? never : E[K] : never : never;
};
type InvalidContractName<K> = K extends "then" ? true : K extends `$${string}` | `rpc.${string}` | "func" | `func.${string}` ? true : false;
/**
 * Maps every request, notification or stream with a reserved name to `never`
 */
type ValidateNames<T> = {
    [K in keyof T]: InvalidContractName<K> extends true ? never : T[K];
};
/**
 * Names a type in a contract, such as the params of a stream
 */
declare function type<T>(): TypeDef<T>;
declare function request<P = void, R = void>(): RequestDef<P, R>;
declare function notification<P = void>(): NotificationDef<P>;
declare function method<P = void, R = void>(): MethodDef<P, R>;
/**
 * An event of a stream. Binary events carry an `ArrayBuffer`: `event<ArrayBuffer>({ binary: true })`
 */
declare function event<T = void>(options?: EventOptions): EventDef<T>;
declare function stream<P = void, M extends Record<string, MethodDef<unknown, unknown>> = Record<never, never>, E extends Record<string, EventDef<unknown>> = Record<never, never>>(definition: {
    params?: TypeDef<P>;
    methods?: M & NoInfer<ValidateMethods<M>>;
    events?: E & NoInfer<ValidateEvents<E>>;
}): StreamDef<P, M, E>;
declare function contract<Rq extends Record<string, RequestDef<unknown, unknown>> = Record<never, never>, N extends Record<string, NotificationDef<unknown>> = Record<never, never>, S extends Record<string, StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, Record<string, EventDef<unknown>>>> = Record<never, never>>(definition: {
    requests?: Rq & NoInfer<ValidateNames<Rq>>;
    notifications?: N & NoInfer<ValidateNames<N>>;
    streams?: S & NoInfer<ValidateNames<S>>;
}): Contract<Rq, N, S>;

type CallKind = "request" | "notification" | "stream.open" | "stream.method";
interface StreamInfo {
    readonly id: number;
    readonly name: string;
}
/**
 * One call passing through the middleware of a peer
 */
interface Call {
    readonly direction: "incoming" | "outgoing";
    readonly kind: CallKind;
    /**
     * The request, notification or stream name; for `stream.method`, the method of the stream
     */
    readonly method: string;
    /**
     * The decoded params. A middleware may replace them before calling `next`
     */
    params: unknown;
    readonly peer: Peer;
    /**
     * Incoming calls: aborted when the peer (or, for stream calls, the stream) closes. Outgoing calls:
     * the caller's signal, if any
     */
    readonly signal: AbortSignal | undefined;
    /**
     * The stream a `stream.open` or `stream.method` call belongs to
     */
    readonly stream?: StreamInfo;
}
/**
 * Koa-style middleware: runs around the rest of the chain. Return without calling `next` to answer
 * the call yourself, throw to fail it, catch what `next` throws to map errors. The result of a
 * notification is ignored
 */
type Middleware = (call: Call, next: () => Promise<unknown>) => PromiseOrValue<unknown>;

interface CallOptions {
    /**
     * Aborts the call: the returned promise rejects with the signal's reason. A stream opened with a
     * signal is closed when the signal aborts later
     */
    signal?: AbortSignal;
    /**
     * Gives up on the call when it is not answered within this many milliseconds: the returned
     * promise rejects with json-rpc's `RequestTimeoutException`. For a stream it limits the opening
     * only. Overrides the peer's `requestTimeout`; `Infinity` disables it for this call
     */
    timeout?: number;
}
/**
 * What a handler learns about the call it serves
 */
interface CallContext {
    readonly peer: Peer;
    /**
     * The request, notification, stream or stream method name
     */
    readonly method: string;
    /**
     * Aborted when the peer closes, for stream handlers and stream methods when the stream closes,
     * and for requests when the other side cancels them (with the `cancellation` option)
     */
    readonly signal: AbortSignal;
}
type StreamState = "opening" | "open" | "closing" | "closed";
interface StreamCloseEvent {
    readonly code: number;
    readonly reason?: string;
}
/**
 * What an acceptor may emit for an event: binary events take any bytes
 */
type EmitValue<T> = [T] extends [ArrayBuffer] ? ArrayBuffer | ArrayBufferView : T;
type IsOptional<P> = unknown extends P ? true : [
    P
] extends [void] ? true : [P] extends [undefined] ? true : false;
type CallFunction<P, R> = IsOptional<P> extends true ? (params?: P, options?: CallOptions) => Promise<R> : (params: P, options?: CallOptions) => Promise<R>;
type NotifyFunction<P> = IsOptional<P> extends true ? (params?: P) => Promise<void> : (params: P) => Promise<void>;
/**
 * Members every stream handle has
 */
interface StreamBuiltins {
    /**
     * `opening` until the acceptor answers, `open`, `closing` after `close()` until the acceptor
     * confirms, then `closed`
     */
    readonly state: Variable<StreamState>;
    readonly alive: boolean;
    /**
     * Fires once when the stream closes for any reason: `close()`, the acceptor closing it (its code),
     * or the connection closing (code 1006)
     */
    readonly onClose: EventObserver<StreamCloseEvent>;
    /**
     * Resolves with the close event when the stream closes; never rejects
     */
    readonly closed: Promise<StreamCloseEvent>;
    /**
     * Closes the stream. Calling it again, or on a closed stream, does nothing
     */
    close(code?: number, reason?: string): void;
    /**
     * The same as `close()`
     */
    dispose(): void;
}
type StreamMethods<S> = S extends StreamDef<unknown, infer M, Record<string, EventDef<unknown>>> ? {
    [K in keyof M]: CallFunction<ParamsOf<M[K]>, ResultOf<M[K]>>;
} : never;
type StreamEvents<S> = S extends StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, infer E> ? {
    readonly [K in keyof E & string as `on${Capitalize<K>}`]: EventObserver<EventValue<E[K]>>;
} : never;
/**
 * The client side of an open stream: its methods, an `on<Event>` observer per event and the
 * built-ins. The first subscriber of an event subscribes the stream to it on the acceptor, the last
 * unsubscribe ends that subscription
 */
type StreamHandle<S> = StreamBuiltins & StreamMethods<S> & StreamEvents<S>;
type StreamOpener<S> = CallFunction<ParamsOf<S>, StreamHandle<S>>;
/**
 * The client of a contract: a plain object with a function per request, notification and stream
 */
type Client<C> = C extends Contract<infer Rq, infer N, infer S> ? {
    readonly [K in keyof Rq]: CallFunction<ParamsOf<Rq[K]>, ResultOf<Rq[K]>>;
} & {
    readonly [K in keyof N]: NotifyFunction<ParamsOf<N[K]>>;
} & {
    readonly [K in keyof S]: StreamOpener<S[K]>;
} : never;
/**
 * A client built from an interface: every member is a request with the member's name
 */
type InterfaceClient<T> = {
    readonly [K in keyof T]: T[K] extends (params: infer P, ...rest: never[]) => infer R ? CallFunction<P, Awaited<R>> : never;
};
/**
 * The acceptor side of a stream, given to its handler
 */
/** The events of a stream that went out and the opener has not acknowledged yet */
interface StreamInFlight {
    readonly events: number;
    /** Their cost: bytes for binary events, `creditSize` for the others */
    readonly bytes: number;
    /** How long the oldest of them has waited for its acknowledgement; 0 when none waits */
    readonly oldestMs: number;
}
interface StreamContext<S = StreamDef> {
    readonly id: number;
    readonly name: string;
    /**
     * Aborted when the stream closes
     */
    readonly signal: AbortSignal;
    readonly closed: boolean;
    /**
     * What went out and the opener has not acknowledged yet: a way to see how far behind it is (events, bytes, and
     * how long the oldest has waited). Always zero when the opener grants no window
     */
    readonly inFlight: StreamInFlight;
    /**
     * Sends an event to the opener. Resolves with `false` when it was not sent: the opener is not
     * subscribed to it, a lossy event met a congested channel, or the stream is closed. A lossless
     * event waits for stream credits first
     */
    emit<K extends EventNames<S>>(event: K, value: EmitValue<EventValueByName<S, K>>): Promise<boolean>;
    isSubscribed(event: EventNames<S>): boolean;
    /**
     * Closes the stream and tells the opener
     */
    close(code?: number, reason?: string): void;
}
type EventNames<S> = S extends StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, infer E> ? keyof E & string : string;
type EventValueByName<S, K> = S extends StreamDef<unknown, Record<string, MethodDef<unknown, unknown>>, infer E> ? K extends keyof E ? EventValue<E[K]> : unknown : unknown;
interface StreamHooks<S> {
    /**
     * Called after the opener subscribed to an event, and after a sticky value was replayed to it
     */
    subscribed?(event: EventNames<S>): void;
    unsubscribed?(event: EventNames<S>): void;
    /**
     * Called once when the stream closes for any reason
     */
    dispose?(): void;
}
/**
 * What a stream handler returns: the stream's methods and the optional hooks
 */
type StreamImplementation<S> = (S extends StreamDef<unknown, infer M, Record<string, EventDef<unknown>>> ? {
    [K in keyof M]: (params: ParamsOf<M[K]>, context: CallContext) => PromiseOrValue<ResultOf<M[K]>>;
} : Record<string, unknown>) & StreamHooks<S>;
type StreamHandler<S> = (params: ParamsOf<S>, stream: StreamContext<S>, context: CallContext) => PromiseOrValue<StreamImplementation<S>>;
/**
 * What `peer.expose(contract, implementation)` takes: a function per request, notification and
 * stream of the contract. A class implementing it is the usual form
 */
type Implementation<C> = C extends Contract<infer Rq, infer N, infer S> ? {
    [K in keyof Rq]: (params: ParamsOf<Rq[K]>, context: CallContext) => PromiseOrValue<ResultOf<Rq[K]>>;
} & {
    [K in keyof N]: (params: ParamsOf<N[K]>, context: CallContext) => PromiseOrValue<void>;
} & {
    [K in keyof S]: StreamHandler<S[K]>;
} : never;

type PeerState = "connecting" | "open" | "closed";
interface PeerOptions extends rpc.PeerOptions {
    /**
     * Lossy stream events are dropped while the channel's `bufferedAmount` is above this many bytes
     * @default 1048576
     */
    lossyThreshold?: number;
    /**
     * The credit window, in bytes, this peer grants for lossless events of the streams it opens. The
     * acceptor stops sending once that many bytes are unacknowledged. `0` turns credits off
     * @default 1048576
     */
    streamWindow?: number;
}
type RequestHandler<P = unknown, R = unknown> = (params: P, context: CallContext) => PromiseOrValue<R>;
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
declare class Peer implements IDisposable {
    private readonly _rpc;
    private readonly _text;
    private readonly _binary;
    private readonly _codec;
    private readonly _callbacks;
    private readonly _references;
    private readonly _logger;
    private readonly _state;
    private readonly _onClose;
    private readonly _onGeneralError;
    private readonly _notifications;
    private readonly _incoming;
    private readonly _outgoing;
    private readonly _opened;
    private readonly _accepted;
    private readonly _streamHandlers;
    private readonly _abort;
    private readonly _disposables;
    private readonly _lossyThreshold;
    private readonly _streamWindow;
    private _inboxTail;
    private _closeEvent;
    private _closed;
    private _streamIds;
    constructor(text: TextChannel, binary?: BinaryChannel, options?: PeerOptions);
    /**
     * A peer over a text channel and a binary channel, such as the two halves of one WebSocket
     */
    static fromChannels(channels: [TextChannel, BinaryChannel], options?: PeerOptions): Peer;
    /**
     * A peer over one ordered channel that carries both text and binary messages
     */
    static fromDuplex(channel: DuplexChannel, options?: PeerOptions): Peer;
    static fromWebSocket(socket: WebSocketLike, options?: PeerOptions): Peer;
    /**
     * A peer over an RTCDataChannel. The data channel must be ordered and reliable
     */
    static fromDataChannel(channel: DataChannelLike, options?: PeerOptions): Peer;
    get id(): string;
    get state(): Variable<PeerState>;
    get closed(): boolean;
    /**
     * Fires once when the connection closes or the peer is disposed, with the channel's close code
     * and reason when it gave them
     */
    get onClose(): EventObserver<ChannelCloseEvent>;
    /**
     * Errors the other side sent without a request id
     */
    get onGeneralError(): EventObserver<rpc.Error>;
    /**
     * The underlying JSON-RPC peer, for its tracer and ordinal
     */
    get rpc(): rpc.Peer;
    /**
     * How many callbacks this peer has serialized and still listens for
     */
    get callbackCount(): number;
    /**
     * Registers a type mapper. Mappers are tried in registration order; registering a name again
     * replaces that mapper in place. `date` and `function` are registered by every peer
     */
    setTypeMapper(type: string, mapper: TypeMapper<unknown>): void;
    /**
     * Stops listening for the callback's `func.<uuid>` notifications, for every time it was sent.
     * Returns how many registrations were released. All of them are released when the peer closes
     */
    releaseCallback(callback: (...args: never[]) => unknown): number;
    /**
     * Adds middleware around every incoming request, notification, stream open and stream method
     * call. Middleware runs in the order it was added
     */
    use(middleware: Middleware): Disposiq;
    /**
     * Adds middleware around every outgoing request, notification, stream open and stream method
     * call
     */
    useOutgoing(middleware: Middleware): Disposiq;
    /**
     * Sends a request and resolves with its decoded result. Bytes as params travel on the binary
     * channel
     */
    request<R = unknown>(method: string, params?: unknown, options?: CallOptions): Promise<R>;
    /**
     * Sends a notification. Bytes as params are sent as a binary notification
     */
    notify(method: string, params?: unknown): Promise<void>;
    /**
     * Sends a binary notification: the method name, `\n`, then the bytes
     */
    sendBinary(method: string, data: BinaryData | Blob): Promise<void>;
    /**
     * Opens a stream by name. The handle's `on<Event>` members are events and its other members are
     * methods
     */
    openStream<S extends StreamDef = StreamDef>(name: string, params?: unknown, options?: CallOptions): Promise<StreamHandle<S>>;
    /**
     * The notifications sent with `method`, JSON and binary alike; binary ones carry an
     * `ArrayBuffer`
     */
    onNotification(method: string): EventObserver<unknown>;
    onNotification(method: string, listener: (params: unknown) => void): Disposiq;
    /**
     * Binary notifications sent with `method`
     */
    onBinary(method: string): EventObserver<ArrayBuffer>;
    /**
     * Serves requests for `method`. The handler's result is the response; `undefined` answers with
     * `null`. Bytes as the result travel on the binary channel
     */
    handle<P = unknown, R = unknown>(method: string, handler: RequestHandler<P, R>): Disposiq;
    /**
     * Serves the stream `name`. The handler returns the stream's implementation: its methods and the
     * optional `subscribed`, `unsubscribed` and `dispose` hooks. Pass the stream's definition to get
     * its event options (sticky, binary, lossy) and to accept only its methods and events
     */
    handleStream<S extends StreamDef = StreamDef>(name: string, handler: StreamHandler<S>, definition?: S): Disposiq;
    /**
     * Serves a contract with an implementation, usually a class instance: a handler per request, a
     * listener per notification and a stream handler per stream, all called with the instance as
     * `this`
     */
    expose<C extends Contract>(contract: C, implementation: Implementation<C>): Disposiq;
    /**
     * Serves every method of an object as a request with the method's name. For a class instance,
     * the methods of its class (not of base classes); for a plain object, its own functions. Names
     * starting with `_` or `#` are skipped
     */
    expose(implementation: object): Disposiq;
    /**
     * The client of a contract: a plain object with a function per request, notification and stream
     */
    client<C extends Contract>(contract: C): Client<C>;
    /**
     * A client for an interface: every member is a request with the member's name. Members runtimes
     * and frameworks probe (`then`, `toJSON`, `toString`, symbols, ...) are `undefined`
     */
    client<T>(): InterfaceClient<T>;
    /**
     * Alias of {@link request}
     */
    sendRequest(method: string, params?: unknown): Promise<unknown>;
    /**
     * Alias of {@link notify}
     */
    sendNotification(method: string, params?: unknown): Promise<void>;
    /**
     * Sends an error, answering the request `id` or, without one, as a general error
     */
    sendError(error: rpc.Error, id?: rpc.RequestId): Promise<void>;
    /**
     * Alias of {@link handle}: the handler gets the params only
     */
    setRequestHandler(method: string, listener: (params: unknown) => PromiseOrValue<unknown>): Disposiq;
    /**
     * Closes the channel. The peer closes when the channel reports it
     */
    close(code?: number, reason?: string): PromiseOrValue<void>;
    /**
     * Closes the peer without waiting for the channel: every stream closes with code 1006, pending
     * requests reject with `ConnectionClosedException`
     */
    dispose(): void;
    private _assertOpen;
    private _call;
    private _runOutgoing;
    private _runIncoming;
    private _sendRequest;
    private _sendNotification;
    private _sendFrame;
    private _encodeRoot;
    private _decodeRoot;
    private _encodeResult;
    /**
     * An error the other side answered with, as an `RpcException` with its data decoded
     */
    private _remoteError;
    /**
     * The error a failed handler answers with: an RPC error as it is (data encoded), anything else as
     * `-32000` with the error's message
     */
    private _toRpcError;
    /**
     * Decodes incoming data and delivers it in the order the messages arrived, even when a type
     * mapper decodes asynchronously
     */
    private _receive;
    private _setInboxTail;
    private _safely;
    private _listen;
    private _serveRequest;
    /**
     * Serves a jrx protocol request: decodes the envelope, runs `serve` and encodes its envelope
     */
    private _serve;
    private _acceptStream;
    private _serveStreamMethod;
    private _openStream;
    private _receiveFrame;
    private _deliverNotification;
    private _receiveGeneralError;
    private _handleClose;
}
/**
 * Creates a peer from a text channel and a binary channel, with an optional id and logger
 */
declare function initPeer(channels: [TextChannel, BinaryChannel], id?: string, logger?: rpc.Logger): Peer;

type Callback = Function;
interface CallbackPayload {
    uuid: string;
    argumentCount: number;
    functionName: string;
    paramName: string | undefined;
}
/**
 * The `function` type mapper. A function inside params or a result becomes
 * `{uuid, argumentCount, functionName, paramName}`; the other side calls it by sending the
 * notification `func.<uuid>` with the argument as params.
 *
 * Every serialized function registers a listener for its `func.<uuid>` notification. The listener
 * lives until {@link release} is called for the function or the peer closes, whichever comes first
 */
declare class CallbackMapper implements TypeMapper<Callback> {
    private readonly _peer;
    private readonly _logger;
    private readonly _registrations;
    constructor(peer: Peer, logger: Logger);
    get size(): number;
    canSerialize(value: unknown): value is Callback;
    serialize(value: Callback, key?: string): CallbackPayload;
    deserialize(value: CallbackPayload | null | undefined): Callback;
    /**
     * Releases every registration of `callback`. Returns how many there were
     */
    release(callback: Callback): number;
    releaseAll(): void;
}

/**
 * A call on a stream that is closed, or that closed while the call was in flight
 */
declare class StreamClosedError extends Error {
    readonly code: number;
    readonly reason?: string;
    constructor(code: number, reason?: string);
}

/**
 * Method names jrx adds on top of plain JSON-RPC. A peer or relay that does not know them forwards
 * or rejects them like any other method
 */
declare const Methods: Readonly<{
    streamOpen: "$stream.open";
    streamMethod: "$stream.method";
    streamSubscribe: "$stream.subscribe";
    streamUnsubscribe: "$stream.unsubscribe";
    streamAck: "$stream.ack";
    streamClose: "$stream.close";
    streamEvent: "$stream.event";
    streamClosed: "$stream.closed";
    binary: "$binary";
}>;
/**
 * Prefix of the notification a callback (a `function` typed value) is called with
 */
declare const callbackMethodPrefix: "func.";
/**
 * Close codes of a stream, after the WebSocket ones
 */
declare const CloseCodes: Readonly<{
    normal: 1000;
    abnormal: 1006;
    error: 1011;
}>;
/**
 * JSON-RPC error codes jrx answers with, in the server-defined range
 */
declare const ErrorCodes: Readonly<{
    streamClosed: -32010;
}>;

export { type BinaryChannel, type BinaryData, BufferMapper, type Buffered, type Call, type CallContext, type CallFunction, type CallKind, type CallOptions, CallbackMapper, type ChannelCloseEvent, type Client, CloseCodes, Codec, type Contract, type DataChannelLike, DateMapper, type DuplexChannel, type EmitValue, ErrorCodes, type EventDef, type EventNames, type EventOptions, type EventValue, type Implementation, type InterfaceClient, type MethodDef, Methods, type Middleware, type NotificationDef, type NotifyFunction, type ParamsOf, Peer, type PeerOptions, type PeerState, type RequestDef, type RequestHandler, type ReservedStreamMember, type ResultOf, type StreamBuiltins, type StreamCloseEvent, StreamClosedError, type StreamContext, type StreamDef, type StreamEvents, type StreamHandle, type StreamHandler, type StreamHooks, type StreamImplementation, type StreamInFlight, type StreamInfo, type StreamMethods, type StreamOpener, type StreamState, type TextChannel, type TypeDef, type TypeMapper, type TypedValue, type ValidateEvents, type ValidateMethods, type ValidateNames, type WebSocketLike, callbackMethodPrefix, contract, dataChannelChannel, decodeBinaryFrame, encodeBinaryFrame, event, initPeer, isBinary, isTypedValue, method, notification, request, reservedStreamMembers, reservedTypeNames, splitDuplexChannel, stream, streamImplementationHooks, type, webSocketChannel };
