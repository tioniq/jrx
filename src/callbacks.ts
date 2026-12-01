import type { Disposiq } from "@tioniq/disposiq"
import { ConnectionClosedException, type Logger } from "@tioniq/json-rpc"
import type { TypeMapper } from "./codec.ts"
import type { Peer } from "./peer.ts"
import { callbackMethodPrefix } from "./protocol.ts"
import { isPromise, uuid } from "./utils.ts"

// biome-ignore lint/complexity/noBannedTypes: a callback of any shape
type Callback = Function

interface CallbackPayload {
  uuid: string
  argumentCount: number
  functionName: string
  paramName: string | undefined
}

/**
 * The `function` type mapper. A function inside params or a result becomes
 * `{uuid, argumentCount, functionName, paramName}`; the other side calls it by sending the
 * notification `func.<uuid>` with the argument as params.
 *
 * Every serialized function registers a listener for its `func.<uuid>` notification. The listener
 * lives until {@link release} is called for the function or the peer closes, whichever comes first
 */
export class CallbackMapper implements TypeMapper<Callback> {
  private readonly _peer: Peer
  private readonly _logger: Logger
  private readonly _registrations = new Map<Callback, Map<string, Disposiq>>()

  constructor(peer: Peer, logger: Logger) {
    this._peer = peer
    this._logger = logger
  }

  get size(): number {
    let size = 0
    for (const registrations of this._registrations.values()) {
      size += registrations.size
    }
    return size
  }

  canSerialize(value: unknown): value is Callback {
    return typeof value === "function"
  }

  serialize(value: Callback, key?: string): CallbackPayload {
    const id = uuid()
    const method = callbackMethodPrefix + id
    const subscription = this._peer
      .onNotification(method)
      .subscribe((argument) => {
        const result = value(argument)
        if (isPromise(result)) {
          result.catch((e) =>
            this._logger.error("Callback failed", { method, error: e }),
          )
        }
      })
    let registrations = this._registrations.get(value)
    if (registrations === undefined) {
      registrations = new Map()
      this._registrations.set(value, registrations)
    }
    registrations.set(method, subscription)
    return {
      uuid: id,
      argumentCount: value.length,
      functionName: value.name,
      paramName: key,
    }
  }

  deserialize(value: CallbackPayload | null | undefined): Callback {
    if (value == null) {
      return undefined as unknown as Callback
    }
    const method = callbackMethodPrefix + value.uuid
    const peer = this._peer
    const logger = this._logger
    return (argument: unknown) =>
      peer.notify(method, argument).catch((e) => {
        if (e instanceof ConnectionClosedException) {
          return
        }
        logger.error("Calling a remote callback failed", { method, error: e })
      })
  }

  /**
   * Releases every registration of `callback`. Returns how many there were
   */
  release(callback: Callback): number {
    const registrations = this._registrations.get(callback)
    if (registrations === undefined) {
      return 0
    }
    this._registrations.delete(callback)
    for (const [method, subscription] of registrations) {
      subscription.dispose()
      this._peer._dropNotification(method)
    }
    return registrations.size
  }

  releaseAll(): void {
    for (const callback of Array.from(this._registrations.keys())) {
      this.release(callback)
    }
  }
}
