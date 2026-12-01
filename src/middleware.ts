import type { Peer } from "./peer.ts"
import type { PromiseOrValue } from "./utils.ts"

export type CallKind =
  | "request"
  | "notification"
  | "stream.open"
  | "stream.method"

export interface StreamInfo {
  readonly id: number
  readonly name: string
}

/**
 * One call passing through the middleware of a peer
 */
export interface Call {
  readonly direction: "incoming" | "outgoing"
  readonly kind: CallKind
  /**
   * The request, notification or stream name; for `stream.method`, the method of the stream
   */
  readonly method: string
  /**
   * The decoded params. A middleware may replace them before calling `next`
   */
  params: unknown
  readonly peer: Peer
  /**
   * Incoming calls: aborted when the peer (or, for stream calls, the stream) closes. Outgoing calls:
   * the caller's signal, if any
   */
  readonly signal: AbortSignal | undefined
  /**
   * The stream a `stream.open` or `stream.method` call belongs to
   */
  readonly stream?: StreamInfo
}

/**
 * Koa-style middleware: runs around the rest of the chain. Return without calling `next` to answer
 * the call yourself, throw to fail it, catch what `next` throws to map errors. The result of a
 * notification is ignored
 */
export type Middleware = (
  call: Call,
  next: () => Promise<unknown>,
) => PromiseOrValue<unknown>

export function runMiddleware(
  middleware: readonly Middleware[],
  call: Call,
  final: () => PromiseOrValue<unknown>,
): Promise<unknown> {
  const dispatch = (index: number): Promise<unknown> => {
    try {
      if (index === middleware.length) {
        return Promise.resolve(final())
      }
      let called = false
      return Promise.resolve(
        middleware[index](call, () => {
          if (called) {
            return Promise.reject(new Error("next() called more than once"))
          }
          called = true
          return dispatch(index + 1)
        }),
      )
    } catch (e) {
      return Promise.reject(e)
    }
  }
  return dispatch(0)
}
