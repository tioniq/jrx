import type { EventObserver, Variable } from "@tioniq/eventiq"
import type {
  Contract,
  EventDef,
  EventValue,
  MethodDef,
  ParamsOf,
  ResultOf,
  StreamDef,
} from "./contract.ts"
import type { Peer } from "./peer.ts"
import type { PromiseOrValue } from "./utils.ts"

export interface CallOptions {
  /**
   * Aborts the call: the returned promise rejects with the signal's reason. A stream opened with a
   * signal is closed when the signal aborts later
   */
  signal?: AbortSignal

  /**
   * Gives up on the call when it is not answered within this many milliseconds: the returned
   * promise rejects with json-rpc's `RequestTimeoutException`. For a stream it limits the opening
   * only. Overrides the peer's `requestTimeout`; `Infinity` disables it for this call
   */
  timeout?: number
}

/**
 * What a handler learns about the call it serves
 */
export interface CallContext {
  readonly peer: Peer
  /**
   * The request, notification, stream or stream method name
   */
  readonly method: string
  /**
   * Aborted when the peer closes, for stream handlers and stream methods when the stream closes,
   * and for requests when the other side cancels them (with the `cancellation` option)
   */
  readonly signal: AbortSignal
}

export type StreamState = "opening" | "open" | "closing" | "closed"

export interface StreamCloseEvent {
  readonly code: number
  readonly reason?: string
}

/**
 * What an acceptor may emit for an event: binary events take any bytes
 */
export type EmitValue<T> = [T] extends [ArrayBuffer]
  ? ArrayBuffer | ArrayBufferView
  : T

type IsOptional<P> = unknown extends P
  ? true
  : // biome-ignore lint/suspicious/noConfusingVoidType: void params mean the call takes none
    [P] extends [void]
    ? true
    : [P] extends [undefined]
      ? true
      : false

export type CallFunction<P, R> = IsOptional<P> extends true
  ? (params?: P, options?: CallOptions) => Promise<R>
  : (params: P, options?: CallOptions) => Promise<R>

export type NotifyFunction<P> = IsOptional<P> extends true
  ? (params?: P) => Promise<void>
  : (params: P) => Promise<void>

/**
 * Members every stream handle has
 */
export interface StreamBuiltins {
  /**
   * `opening` until the acceptor answers, `open`, `closing` after `close()` until the acceptor
   * confirms, then `closed`
   */
  readonly state: Variable<StreamState>
  readonly alive: boolean
  /**
   * Fires once when the stream closes for any reason: `close()`, the acceptor closing it (its code),
   * or the connection closing (code 1006)
   */
  readonly onClose: EventObserver<StreamCloseEvent>
  /**
   * Resolves with the close event when the stream closes; never rejects
   */
  readonly closed: Promise<StreamCloseEvent>

  /**
   * Closes the stream. Calling it again, or on a closed stream, does nothing
   */
  close(code?: number, reason?: string): void

  /**
   * The same as `close()`
   */
  dispose(): void
}

export type StreamMethods<S> = S extends StreamDef<
  unknown,
  infer M,
  Record<string, EventDef<unknown>>
>
  ? { [K in keyof M]: CallFunction<ParamsOf<M[K]>, ResultOf<M[K]>> }
  : never

export type StreamEvents<S> = S extends StreamDef<
  unknown,
  Record<string, MethodDef<unknown, unknown>>,
  infer E
>
  ? {
      readonly [K in keyof E & string as `on${Capitalize<K>}`]: EventObserver<
        EventValue<E[K]>
      >
    }
  : never

/**
 * The client side of an open stream: its methods, an `on<Event>` observer per event and the
 * built-ins. The first subscriber of an event subscribes the stream to it on the acceptor, the last
 * unsubscribe ends that subscription
 */
export type StreamHandle<S> = StreamBuiltins &
  StreamMethods<S> &
  StreamEvents<S>

export type StreamOpener<S> = CallFunction<ParamsOf<S>, StreamHandle<S>>

/**
 * The client of a contract: a plain object with a function per request, notification and stream
 */
export type Client<C> = C extends Contract<infer Rq, infer N, infer S>
  ? {
      readonly [K in keyof Rq]: CallFunction<ParamsOf<Rq[K]>, ResultOf<Rq[K]>>
    } & {
      readonly [K in keyof N]: NotifyFunction<ParamsOf<N[K]>>
    } & {
      readonly [K in keyof S]: StreamOpener<S[K]>
    }
  : never

/**
 * A client built from an interface: every member is a request with the member's name
 */
export type InterfaceClient<T> = {
  readonly [K in keyof T]: T[K] extends (
    params: infer P,
    ...rest: never[]
  ) => infer R
    ? CallFunction<P, Awaited<R>>
    : never
}

/**
 * The acceptor side of a stream, given to its handler
 */
/** The events of a stream that went out and the opener has not acknowledged yet */
export interface StreamInFlight {
  readonly events: number
  /** Their cost: bytes for binary events, `creditSize` for the others */
  readonly bytes: number
  /** How long the oldest of them has waited for its acknowledgement; 0 when none waits */
  readonly oldestMs: number
}

export interface StreamContext<S = StreamDef> {
  readonly id: number
  readonly name: string
  /**
   * Aborted when the stream closes
   */
  readonly signal: AbortSignal
  readonly closed: boolean
  /**
   * What went out and the opener has not acknowledged yet: a way to see how far behind it is (events, bytes, and
   * how long the oldest has waited). Always zero when the opener grants no window
   */
  readonly inFlight: StreamInFlight

  /**
   * Sends an event to the opener. Resolves with `false` when it was not sent: the opener is not
   * subscribed to it, a lossy event met a congested channel, or the stream is closed. A lossless
   * event waits for stream credits first
   */
  emit<K extends EventNames<S>>(
    event: K,
    value: EmitValue<EventValueByName<S, K>>,
  ): Promise<boolean>

  isSubscribed(event: EventNames<S>): boolean

  /**
   * Closes the stream and tells the opener
   */
  close(code?: number, reason?: string): void
}

export type EventNames<S> = S extends StreamDef<
  unknown,
  Record<string, MethodDef<unknown, unknown>>,
  infer E
>
  ? keyof E & string
  : string

type EventValueByName<S, K> = S extends StreamDef<
  unknown,
  Record<string, MethodDef<unknown, unknown>>,
  infer E
>
  ? K extends keyof E
    ? EventValue<E[K]>
    : unknown
  : unknown

export interface StreamHooks<S> {
  /**
   * Called after the opener subscribed to an event, and after a sticky value was replayed to it
   */
  subscribed?(event: EventNames<S>): void

  unsubscribed?(event: EventNames<S>): void

  /**
   * Called once when the stream closes for any reason
   */
  dispose?(): void
}

/**
 * What a stream handler returns: the stream's methods and the optional hooks
 */
export type StreamImplementation<S> = (S extends StreamDef<
  unknown,
  infer M,
  Record<string, EventDef<unknown>>
>
  ? {
      [K in keyof M]: (
        params: ParamsOf<M[K]>,
        context: CallContext,
      ) => PromiseOrValue<ResultOf<M[K]>>
    }
  : Record<string, unknown>) &
  StreamHooks<S>

export type StreamHandler<S> = (
  params: ParamsOf<S>,
  stream: StreamContext<S>,
  context: CallContext,
) => PromiseOrValue<StreamImplementation<S>>

/**
 * What `peer.expose(contract, implementation)` takes: a function per request, notification and
 * stream of the contract. A class implementing it is the usual form
 */
export type Implementation<C> = C extends Contract<infer Rq, infer N, infer S>
  ? {
      [K in keyof Rq]: (
        params: ParamsOf<Rq[K]>,
        context: CallContext,
      ) => PromiseOrValue<ResultOf<Rq[K]>>
    } & {
      [K in keyof N]: (
        params: ParamsOf<N[K]>,
        context: CallContext,
      ) => PromiseOrValue<void>
    } & {
      [K in keyof S]: StreamHandler<S[K]>
    }
  : never
