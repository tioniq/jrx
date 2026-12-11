import { isBinary } from "./binary.ts"
import {
  type EventOptions,
  type StreamDef,
  assertEventName,
  assertMethodName,
} from "./contract.ts"
import type { Peer } from "./peer.ts"
import { CloseCodes, Methods } from "./protocol.ts"
import type {
  CallContext,
  StreamContext,
  StreamImplementation,
  StreamInFlight,
} from "./types.ts"
import { isPromise, noop } from "./utils.ts"

const defaultEventOptions: Required<EventOptions> = Object.freeze({
  sticky: false,
  binary: false,
  lossy: false,
})

/**
 * The acceptor's side of a stream
 *
 * @internal
 */
export class ServerStream {
  readonly id: number
  readonly name: string
  readonly context: StreamContext
  private readonly _peer: Peer
  private readonly _definition: StreamDef | undefined
  private readonly _abort = new AbortController()
  private readonly _subscribed = new Set<string>()
  private readonly _sticky = new Map<string, unknown>()
  private readonly _window: number
  private _state: "opening" | "open" | "closed" = "opening"
  private _implementation: StreamImplementation<StreamDef> | undefined
  /** What went out and the opener has not acknowledged yet, oldest first: cost and when it went */
  private readonly _inFlight: { cost: number; sentAt: number }[] = []
  private _inFlightHead = 0
  private _outstanding = 0
  private _queue: Promise<unknown> | undefined
  private _creditWaiter: (() => void) | undefined

  constructor(
    peer: Peer,
    id: number,
    name: string,
    window: number,
    definition: StreamDef | undefined,
  ) {
    this._peer = peer
    this.id = id
    this.name = name
    this._window = window
    this._definition = definition
    const stream = this
    this.context = {
      id,
      name,
      get signal() {
        return stream._abort.signal
      },
      get closed() {
        return stream._state === "closed"
      },
      emit: (event: string, value: unknown) => this.emit(event, value),
      isSubscribed: (event: string) => this._subscribed.has(event),
      get inFlight() {
        return stream.inFlight
      },
      close: (code?: number, reason?: string) =>
        this.close(code ?? CloseCodes.normal, reason, true),
    } as StreamContext
  }

  get signal(): AbortSignal {
    return this._abort.signal
  }

  get isOpen(): boolean {
    return this._state === "open"
  }

  callContext(method: string): CallContext {
    return { peer: this._peer, method, signal: this._abort.signal }
  }

  /**
   * Takes the implementation the handler returned. Returns `false` when the stream closed while
   * the handler ran; the implementation is disposed then
   */
  attach(implementation: StreamImplementation<StreamDef>): boolean {
    if (this._state === "closed") {
      this._disposeImplementation(implementation)
      return false
    }
    this._implementation = implementation
    this._state = "open"
    return true
  }

  method(
    name: string,
  ): ((params: unknown, context: CallContext) => unknown) | undefined {
    const implementation = this._implementation as
      | Record<string, unknown>
      | undefined
    if (implementation === undefined) {
      return undefined
    }
    if (this._definition !== undefined) {
      if (
        !Object.prototype.hasOwnProperty.call(this._definition.methods, name)
      ) {
        return undefined
      }
    } else {
      try {
        assertMethodName(name)
      } catch {
        return undefined
      }
      if (name in Object.prototype) {
        return undefined
      }
    }
    const fn = implementation[name]
    if (typeof fn !== "function") {
      return undefined
    }
    return (params, context) => fn.call(implementation, params, context)
  }

  emit(event: string, value: unknown): Promise<boolean> {
    if (this._state === "closed") {
      return Promise.resolve(false)
    }
    let options: Required<EventOptions>
    try {
      options = this._eventOptions(event)
    } catch (e) {
      return Promise.reject(e)
    }
    if (options.binary && !isBinary(value)) {
      return Promise.reject(new TypeError(`The event "${event}" carries bytes`))
    }
    if (options.sticky) {
      this._sticky.set(event, value)
    }
    if (!this._subscribed.has(event)) {
      return Promise.resolve(false)
    }
    return this._deliver(event, value, options)
  }

  subscribe(event: string): void {
    if (this._state !== "open" || this._subscribed.has(event)) {
      return
    }
    if (!this._isKnownEvent(event)) {
      this._peer._logError("Subscription to an unknown stream event", {
        stream: this.name,
        event,
      })
      return
    }
    this._subscribed.add(event)
    if (this._sticky.has(event)) {
      this._deliver(
        event,
        this._sticky.get(event),
        this._eventOptions(event),
      ).catch((e) => this._peer._logError("Sticky event replay failed", e))
    }
    this._hook("subscribed", event)
  }

  unsubscribe(event: string): void {
    if (this._state !== "open" || !this._subscribed.delete(event)) {
      return
    }
    this._hook("unsubscribed", event)
  }

  /** Events the opener has not acknowledged: how many, their cost and how long the oldest has waited */
  get inFlight(): StreamInFlight {
    const events = this._inFlight.length - this._inFlightHead
    const oldest = this._inFlight[this._inFlightHead]
    return {
      events,
      bytes: this._outstanding,
      oldestMs: oldest === undefined ? 0 : Date.now() - oldest.sentAt,
    }
  }

  /** The opener received `events` more of the events that went out, in their order */
  acknowledge(events: number): void {
    if (!(events > 0)) {
      return
    }
    const end = Math.min(
      this._inFlight.length,
      this._inFlightHead + Math.floor(events),
    )
    for (let i = this._inFlightHead; i < end; i++) {
      this._outstanding -= this._inFlight[i]?.cost ?? 0
    }
    this._inFlightHead = end
    if (this._inFlightHead === this._inFlight.length) {
      this._inFlight.length = 0
      this._inFlightHead = 0
    } else if (
      this._inFlightHead > 1024 &&
      this._inFlightHead * 2 > this._inFlight.length
    ) {
      this._inFlight.splice(0, this._inFlightHead)
      this._inFlightHead = 0
    }
    if (this._outstanding < this._window) {
      const waiter = this._creditWaiter
      this._creditWaiter = undefined
      waiter?.()
    }
  }

  /**
   * Closes the stream: aborts its signal, disposes the implementation, and when `notify` is set
   * and the opener was told the stream is open, sends `$stream.closed`
   */
  close(code: number, reason: string | undefined, notify: boolean): void {
    if (this._state === "closed") {
      return
    }
    const wasOpen = this._state === "open"
    this._state = "closed"
    this._peer._streamAcceptedClosed(this)
    this._subscribed.clear()
    this._sticky.clear()
    const waiter = this._creditWaiter
    this._creditWaiter = undefined
    waiter?.()
    this._abort.abort()
    const implementation = this._implementation
    this._implementation = undefined
    if (implementation !== undefined) {
      this._disposeImplementation(implementation)
    }
    if (notify && wasOpen) {
      this._peer._notifyQuietly(Methods.streamClosed, {
        id: this.id,
        code,
        reason,
      })
    }
  }

  private _deliver(
    event: string,
    value: unknown,
    options: Required<EventOptions>,
  ): Promise<boolean> {
    if (options.lossy) {
      if (this._peer._isCongested()) {
        return Promise.resolve(false)
      }
      return this._send(event, value)
    }
    if (this._window <= 0) {
      return this._send(event, value)
    }
    if (this._queue === undefined && this._outstanding < this._window) {
      return this._send(event, value)
    }
    const task = (this._queue ?? Promise.resolve())
      .then(() => this._waitForCredit())
      .then(() => this._send(event, value))
    const tail = task.then(noop, noop)
    this._queue = tail
    tail.then(() => {
      if (this._queue === tail) {
        this._queue = undefined
      }
    })
    return task
  }

  private _waitForCredit(): Promise<void> | undefined {
    if (this._state === "closed" || this._outstanding < this._window) {
      return undefined
    }
    return new Promise<void>((resolve) => {
      this._creditWaiter = resolve
    })
  }

  /**
   * Every event that goes out is kept until the opener acknowledges it, lossy ones too, since the opener counts
   * whatever arrives; without a window the opener acknowledges nothing and nothing is kept
   */
  private _send(event: string, value: unknown): Promise<boolean> {
    if (this._state === "closed") {
      return Promise.resolve(false)
    }
    try {
      const sent = this._peer._sendStreamEvent(
        this.id,
        event,
        value,
        (cost) => {
          if (this._window > 0) {
            this._inFlight.push({ cost, sentAt: Date.now() })
            this._outstanding += cost
          }
        },
      )
      if (isPromise(sent)) {
        return sent.then(
          () => true,
          (e) => {
            this._peer._logError("Sending a stream event failed", e)
            return false
          },
        )
      }
      return Promise.resolve(true)
    } catch (e) {
      this._peer._logError("Sending a stream event failed", e)
      return Promise.resolve(false)
    }
  }

  private _eventOptions(event: string): Required<EventOptions> {
    const definition = this._definition?.events[event]
    if (definition !== undefined) {
      return definition.options
    }
    if (this._definition !== undefined) {
      throw new TypeError(`The stream "${this.name}" has no event "${event}"`)
    }
    return defaultEventOptions
  }

  private _isKnownEvent(event: string): boolean {
    if (this._definition !== undefined) {
      return Object.prototype.hasOwnProperty.call(
        this._definition.events,
        event,
      )
    }
    try {
      assertEventName(event)
      return true
    } catch {
      return false
    }
  }

  private _hook(name: "subscribed" | "unsubscribed", event: string): void {
    const hook = this._implementation?.[name]
    if (typeof hook !== "function") {
      return
    }
    try {
      hook.call(this._implementation, event)
    } catch (e) {
      this._peer._logError(`Stream ${name} hook failed`, e)
    }
  }

  private _disposeImplementation(
    implementation: StreamImplementation<StreamDef>,
  ): void {
    try {
      implementation.dispose?.()
    } catch (e) {
      this._peer._logError("Stream dispose failed", e)
    }
  }
}
