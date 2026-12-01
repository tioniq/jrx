import {
  decodeBinaryFrame,
  decodeBinaryReferencePayload,
  decodeStreamEventPayload,
  encodeBinaryFrame,
  encodeBinaryReference,
  encodeStreamEventHeader,
  isBinary,
} from "../src/binary"
import { fromHex, hex, toArray } from "./helpers"

describe("binary frames", () => {
  it("writes the method, 0x0A, then the payload unchanged", () => {
    const frame = encodeBinaryFrame(
      "screenshot",
      new Uint8Array(fromHex("89504e470a00ff")),
    )
    expect(hex(frame)).toBe("73637265656e73686f740a89504e470a00ff")
  })

  it("splits at the first 0x0A only", () => {
    const decoded = decodeBinaryFrame(
      fromHex("73637265656e73686f740a89504e470a00ff"),
    )
    expect(decoded?.method).toBe("screenshot")
    expect(hex(decoded?.payload as ArrayBuffer)).toBe("89504e470a00ff")
  })

  it("returns nothing for a frame without a separator", () => {
    expect(decodeBinaryFrame(fromHex("73637265656e73686f74"))).toBeUndefined()
  })

  it("accepts an empty payload", () => {
    const decoded = decodeBinaryFrame(encodeBinaryFrame("ping"))
    expect(decoded?.method).toBe("ping")
    expect(decoded?.payload.byteLength).toBe(0)
  })

  it("refuses a method name with a newline", () => {
    expect(() => encodeBinaryFrame("a\nb")).toThrow()
  })

  it("encodes UTF-8 method names", () => {
    const decoded = decodeBinaryFrame(
      encodeBinaryFrame("метод", new Uint8Array([1])),
    )
    expect(decoded?.method).toBe("метод")
  })

  it("recognises binary values", () => {
    expect(isBinary(new ArrayBuffer(1))).toBe(true)
    expect(isBinary(new Uint8Array(1))).toBe(true)
    expect(isBinary(new DataView(new ArrayBuffer(1)))).toBe(true)
    expect(isBinary(Buffer.from([1]))).toBe(true)
    expect(isBinary(new SharedArrayBuffer(1))).toBe(true)
    expect(isBinary([1])).toBe(false)
    expect(isBinary({ byteLength: 1 })).toBe(false)
  })
})

describe("stream event header", () => {
  it("round-trips id, flags, event and data", () => {
    const header = encodeStreamEventHeader(0x01020304, 1, "data")
    expect(hex(header.buffer)).toBe("01020304010464617461")
    const payload = new Uint8Array(header.length + 2)
    payload.set(header)
    payload.set([9, 8], header.length)
    const decoded = decodeStreamEventPayload(payload.buffer)
    expect(decoded).toMatchObject({
      streamId: 0x01020304,
      flags: 1,
      event: "data",
    })
    expect(toArray(decoded?.data as ArrayBuffer)).toEqual([9, 8])
  })

  it("rejects truncated payloads", () => {
    expect(decodeStreamEventPayload(new ArrayBuffer(3))).toBeUndefined()
    const header = encodeStreamEventHeader(1, 0, "data")
    expect(decodeStreamEventPayload(header.slice(0, 7).buffer)).toBeUndefined()
  })

  it("refuses event names longer than 255 bytes", () => {
    expect(() => encodeStreamEventHeader(1, 0, "a".repeat(256))).toThrow()
  })
})

describe("binary references", () => {
  it("round-trips the reference and data", () => {
    const header = encodeBinaryReference(7)
    const payload = new Uint8Array([...header, 5, 6])
    expect(decodeBinaryReferencePayload(payload.buffer)).toEqual({
      reference: 7,
      data: new Uint8Array([5, 6]).buffer,
    })
    expect(decodeBinaryReferencePayload(new ArrayBuffer(2))).toBeUndefined()
  })
})
