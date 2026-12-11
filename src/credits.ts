import { isBinary } from "./binary.ts"

/**
 * What a lossless stream event costs against the opener's credit window, worked out in one walk over the value
 * without serializing it: about the length of its JSON (escapes left out), with the bytes inside it, which travel
 * as `$binary` frames, counted as they are. The acceptor sends this as the event's `size`, so the opener acknowledges
 * exactly what was charged whatever its own decoding makes of the value
 */
export function creditSize(value: unknown): number {
  switch (typeof value) {
    case "string":
      return value.length + 2
    case "number":
    case "bigint":
      return String(value).length
    case "boolean":
      return value ? 4 : 5
    case "object":
      break
    default:
      // undefined, a function or a symbol: JSON leaves it out, or a mapper turns it into a small value
      return 4
  }
  if (value === null) {
    return 4
  }
  if (isBinary(value)) {
    return value.byteLength
  }
  if (Array.isArray(value)) {
    let size = 2 + Math.max(0, value.length - 1)
    for (const item of value) {
      size += creditSize(item)
    }
    return size
  }
  const prototype = Object.getPrototypeOf(value)
  if (prototype !== Object.prototype && prototype !== null) {
    // A Date or another value a type mapper writes: small
    return 16
  }
  let size = 2
  let entries = 0
  for (const key in value) {
    const item = (value as Record<string, unknown>)[key]
    if (item === undefined) {
      continue
    }
    size += key.length + 3 + creditSize(item)
    entries++
  }
  return size + Math.max(0, entries - 1)
}
