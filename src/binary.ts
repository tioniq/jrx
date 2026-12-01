export type BinaryData = ArrayBufferLike | ArrayBufferView

const newLine = 0x0a
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder("utf-8")

export function isBinary(value: unknown): value is BinaryData {
  return (
    value instanceof ArrayBuffer ||
    ArrayBuffer.isView(value) ||
    (typeof SharedArrayBuffer !== "undefined" &&
      value instanceof SharedArrayBuffer)
  )
}

export function toBytes(data: BinaryData): Uint8Array {
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
  }
  return new Uint8Array(data)
}

/**
 * A binary frame: the method name in UTF-8, one `0x0A` byte, then the payload unchanged
 */
export function encodeBinaryFrame(
  method: string,
  ...parts: Uint8Array[]
): ArrayBuffer {
  if (method.indexOf("\n") !== -1) {
    throw new Error("Method name cannot contain newline characters")
  }
  const prefix = textEncoder.encode(`${method}\n`)
  let length = prefix.length
  for (const part of parts) {
    length += part.length
  }
  const frame = new Uint8Array(length)
  frame.set(prefix, 0)
  let offset = prefix.length
  for (const part of parts) {
    frame.set(part, offset)
    offset += part.length
  }
  return frame.buffer
}

/**
 * Splits a binary frame at its first `0x0A`. Returns `undefined` for a frame without one
 */
export function decodeBinaryFrame(
  frame: ArrayBufferLike,
): { method: string; payload: ArrayBuffer } | undefined {
  const bytes = new Uint8Array(frame)
  const index = bytes.indexOf(newLine)
  if (index === -1) {
    return undefined
  }
  return {
    method: textDecoder.decode(bytes.subarray(0, index)),
    payload: bytes.slice(index + 1).buffer,
  }
}

/**
 * Flags of a binary stream event
 */
export const StreamEventFlags: Readonly<{ counted: 1 }> = Object.freeze({
  /**
   * The event counts against the stream's credit window and is acknowledged by the receiver
   */
  counted: 1,
})

/**
 * Header of a binary `$stream.event` payload: `[u32 stream id][u8 flags][u8 event name length]
 * [event name, UTF-8]`, followed by the event data
 */
export function encodeStreamEventHeader(
  streamId: number,
  flags: number,
  event: string,
): Uint8Array {
  const name = textEncoder.encode(event)
  if (name.length > 255) {
    throw new Error("Event name is too long")
  }
  const header = new Uint8Array(6 + name.length)
  const view = new DataView(header.buffer)
  view.setUint32(0, streamId)
  view.setUint8(4, flags)
  view.setUint8(5, name.length)
  header.set(name, 6)
  return header
}

export function decodeStreamEventPayload(
  payload: ArrayBuffer,
):
  | { streamId: number; flags: number; event: string; data: ArrayBuffer }
  | undefined {
  if (payload.byteLength < 6) {
    return undefined
  }
  const view = new DataView(payload)
  const nameLength = view.getUint8(5)
  if (payload.byteLength < 6 + nameLength) {
    return undefined
  }
  return {
    streamId: view.getUint32(0),
    flags: view.getUint8(4),
    event: textDecoder.decode(new Uint8Array(payload, 6, nameLength)),
    data: payload.slice(6 + nameLength),
  }
}

/**
 * Payload of a `$binary` frame: `[u32 reference][data]`
 */
export function encodeBinaryReference(reference: number): Uint8Array {
  const header = new Uint8Array(4)
  new DataView(header.buffer).setUint32(0, reference)
  return header
}

export function decodeBinaryReferencePayload(
  payload: ArrayBuffer,
): { reference: number; data: ArrayBuffer } | undefined {
  if (payload.byteLength < 4) {
    return undefined
  }
  return {
    reference: new DataView(payload).getUint32(0),
    data: payload.slice(4),
  }
}
