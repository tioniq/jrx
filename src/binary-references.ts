import { type BinaryData, isBinary, toBytes } from "./binary.ts"
import type { TypeMapper } from "./codec.ts"
import type { PromiseOrValue } from "./utils.ts"

interface Waiter {
  resolve(data: ArrayBuffer): void
  reject(error: unknown): void
}

/**
 * The `binary` type mapper: bytes inside params or a result travel as a `$binary` frame on the
 * binary channel, and the JSON carries `{"__jsrType": "binary", "__jsrData": {"ref": n}}`.
 *
 * The sender numbers its frames and sends each one before the JSON message that refers to it. A
 * frame that arrives first waits for its message; a message that arrives first waits for its frame.
 * Frames whose message was never decoded (no handler, no listener) are dropped as soon as a later
 * reference is claimed
 */
export class BinaryReferences implements TypeMapper<BinaryData> {
  private readonly _send: (reference: number, data: Uint8Array) => void
  private readonly _received = new Map<number, ArrayBuffer>()
  private readonly _waiting = new Map<number, Waiter>()
  private _next = 0

  constructor(send: (reference: number, data: Uint8Array) => void) {
    this._send = send
  }

  canSerialize(value: unknown): value is BinaryData {
    return isBinary(value)
  }

  serialize(value: BinaryData): { ref: number } {
    this._next = this._next >= 0xffffffff ? 1 : this._next + 1
    const reference = this._next
    this._send(reference, toBytes(value))
    return { ref: reference }
  }

  deserialize(
    value: { ref?: unknown } | null | undefined,
  ): PromiseOrValue<ArrayBuffer> {
    const reference = value?.ref
    if (typeof reference !== "number") {
      throw new Error("Invalid binary reference")
    }
    return this._take(reference)
  }

  receive(reference: number, data: ArrayBuffer): void {
    const waiter = this._waiting.get(reference)
    if (waiter !== undefined) {
      this._waiting.delete(reference)
      waiter.resolve(data)
      return
    }
    this._received.set(reference, data)
  }

  /**
   * Fails every waiting reference and drops every unclaimed frame
   */
  clear(error: unknown): void {
    this._received.clear()
    const waiting = Array.from(this._waiting.values())
    this._waiting.clear()
    for (const waiter of waiting) {
      waiter.reject(error)
    }
  }

  get pending(): number {
    return this._received.size + this._waiting.size
  }

  private _take(reference: number): PromiseOrValue<ArrayBuffer> {
    const data = this._received.get(reference)
    for (const key of this._received.keys()) {
      if (key <= reference) {
        this._received.delete(key)
      }
    }
    if (data !== undefined) {
      return data
    }
    return new Promise<ArrayBuffer>((resolve, reject) => {
      this._waiting.set(reference, { resolve, reject })
    })
  }
}
