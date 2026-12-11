import {
  type EventObserver,
  EventSafeDispatcher,
  MutableVariable,
} from "@tioniq/eventiq"
import {
  type StreamDef,
  assertEventName,
  eventHandleMember,
  eventName,
} from "./contract.ts"
import { StreamClosedError } from "./errors.ts"
import { LazyEvent } from "./lazy-event.ts"
import type { Peer } from "./peer.ts"
import { CloseCodes, Methods } from "./protocol.ts"
import type { CallOptions, StreamCloseEvent, StreamState } from "./types.ts"

/**
 * The opener's side of a stream; handles are views of it
 *
 * @internal
 */
export class ClientStream {
  readonly id: number
  readonly name: string
  readonly state: MutableVariable<StreamState> =
    new MutableVariable<StreamState>("opening")
  readonly closed: Promise<StreamCloseEvent>
  private readonly _peer: Peer
  private readonly _window: number
  private readonly _onClose = new EventSafeDispatcher<StreamCloseEvent>()
  private readonly _events = new Map<string, LazyEvent<unknown>>()
  private readonly _pending = new Set<(error: unknown) => void>()
  private _resolveClosed!: (event: StreamCloseEvent) => void
  private _unacknowledged = 0
  private _ackScheduled = false
  private _detachSignal: (() => void) | undefined

  constructor(peer: Peer, id: number, name: string, window: number) {
    this._peer = peer
    this.id = id
    this.name = name
    this._window = window
    this.closed = new Promise((resolve) => {
      this._resolveClosed = resolve
    })
  }

  get onClose(): EventObserver<StreamCloseEvent> {
    return this._onClose
  }

  get alive(): boolean {
    return this.state.value === "open"
  }

  event(name: string): LazyEvent<unknown> {
    let event = this._events.get(name)
    if (event === undefined) {
      assertEventName(name)
      event = new LazyEvent<unknown>(
        () => this._subscription(Methods.streamSubscribe, name),
        () => this._subscription(Methods.streamUnsubscribe, name),
        (e) => this._peer._logError("Stream event listener failed", e),
      )
      this._events.set(name, event)
    }
    return event
  }

  call(
    method: string,
    params: unknown,
    options?: CallOptions,
  ): Promise<unknown> {
    if (this.state.value !== "open") {
      return Promise.reject(new StreamClosedError(CloseCodes.normal))
    }
    return new Promise((resolve, reject) => {
      this._pending.add(reject)
      this._peer
        ._streamCall(this, method, params, options)
        .then(resolve, reject)
        .then(() => this._pending.delete(reject))
    })
  }

  close(code: number = CloseCodes.normal, reason?: string): void {
    if (this.state.value !== "open") {
      return
    }
    this.state.value = "closing"
    this._peer
      ._streamRequest(Methods.streamClose, { id: this.id, code, reason })
      .then(
        () => this._finish(code, reason),
        () => this._finish(code, reason),
      )
  }

  /** @internal */
  _open(signal: AbortSignal | undefined): void {
    this.state.value = "open"
    if (signal === undefined) {
      return
    }
    const listener = () => this.close(CloseCodes.normal, "aborted")
    signal.addEventListener("abort", listener, { once: true })
    this._detachSignal = () => signal.removeEventListener("abort", listener)
  }

  /**
   * The open was aborted or failed: nobody holds a handle yet
   *
   * @internal
   */
  _abandon(): void {
    if (this.state.value !== "opening") {
      return
    }
    this._finish(CloseCodes.normal, "aborted")
  }

  /**
   * Every event that arrives is counted, listened to or not; the count goes back in one `$stream.ack` once
   * the events that arrived together were delivered, so the acceptor learns what got here without either
   * side measuring anything
   *
   * @internal
   */
  _receiveEvent(event: string, data: unknown): void {
    if (this.state.value === "open") {
      this._events.get(event)?.dispatch(data)
    }
    if (this._window <= 0) {
      return
    }
    this._unacknowledged++
    if (this._ackScheduled) {
      return
    }
    this._ackScheduled = true
    queueMicrotask(() => {
      this._ackScheduled = false
      const events = this._unacknowledged
      this._unacknowledged = 0
      if (events > 0 && this.state.value !== "closed") {
        this._peer._notifyQuietly(Methods.streamAck, { id: this.id, events })
      }
    })
  }

  /** @internal */
  _finish(code: number, reason?: string): void {
    if (this.state.value === "closed") {
      return
    }
    this.state.value = "closed"
    this._peer._streamFinished(this)
    this._detachSignal?.()
    this._detachSignal = undefined
    for (const event of this._events.values()) {
      event.release()
    }
    const error = new StreamClosedError(code, reason)
    const pending = Array.from(this._pending)
    this._pending.clear()
    for (const reject of pending) {
      reject(error)
    }
    const closeEvent: StreamCloseEvent =
      reason === undefined ? { code } : { code, reason }
    this._onClose.dispatch(closeEvent, (e) =>
      this._peer._logError("Stream close listener failed", e),
    )
    this._resolveClosed(closeEvent)
  }

  private _subscription(method: string, event: string): void {
    if (this.state.value !== "open") {
      return
    }
    this._peer._notifyQuietly(method, { id: this.id, event })
  }
}

/**
 * Property names that never become stream methods or requests on a Proxy: what runtimes, test
 * frameworks and `await` probe on any object
 */
const deniedProperties = new Set<string>([
  "then",
  "catch",
  "finally",
  "toJSON",
  "inspect",
  "$$typeof",
  "asymmetricMatch",
  ...Object.getOwnPropertyNames(Object.prototype),
])

export function isDeniedProperty(property: string | symbol): boolean {
  return typeof property === "symbol" || deniedProperties.has(property)
}

function defineBuiltins(handle: object, stream: ClientStream): void {
  Object.defineProperties(handle, {
    state: { get: () => stream.state, enumerable: true },
    alive: { get: () => stream.alive, enumerable: true },
    onClose: { get: () => stream.onClose, enumerable: true },
    closed: { get: () => stream.closed, enumerable: true },
    close: {
      value: (code?: number, reason?: string) => stream.close(code, reason),
      enumerable: true,
    },
    dispose: { value: () => stream.close(), enumerable: true },
  })
}

/**
 * A handle with real properties, generated from the stream's definition
 */
export function createDefinedHandle(
  stream: ClientStream,
  definition: StreamDef,
): object {
  const handle = {}
  defineBuiltins(handle, stream)
  for (const method of Object.keys(definition.methods)) {
    Object.defineProperty(handle, method, {
      value: (params?: unknown, options?: CallOptions) =>
        stream.call(method, params, options),
      enumerable: true,
    })
  }
  for (const event of Object.keys(definition.events)) {
    Object.defineProperty(handle, eventHandleMember(event), {
      get: () => stream.event(event),
      enumerable: true,
    })
  }
  return Object.freeze(handle)
}

/**
 * A handle for a stream opened by name: `on<Event>` members are events, other members are methods
 */
export function createDynamicHandle(stream: ClientStream): object {
  const builtins = {}
  defineBuiltins(builtins, stream)
  const methods = new Map<string, unknown>()
  return new Proxy(builtins, {
    get(target, property) {
      if (typeof property === "symbol" || isDeniedProperty(property)) {
        return undefined
      }
      if (Object.prototype.hasOwnProperty.call(target, property)) {
        return Reflect.get(target, property)
      }
      const event = eventName(property)
      if (event !== undefined) {
        return stream.event(event)
      }
      let method = methods.get(property)
      if (method === undefined) {
        method = (params?: unknown, options?: CallOptions) =>
          stream.call(property, params, options)
        methods.set(property, method)
      }
      return method
    },
    set() {
      return false
    },
  })
}
