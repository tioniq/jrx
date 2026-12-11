import { describe, expect, it } from "@jest/globals"
import { creditSize } from "../src/credits"

describe("creditSize", () => {
  it("is the JSON length of plain values, without building the JSON", () => {
    const values: unknown[] = [
      "hello",
      "",
      42,
      -1.5,
      true,
      false,
      null,
      [],
      [1, "two", false],
      {},
      { a: 1, list: [{ b: "c" }, null], flag: true },
    ]
    for (const value of values) {
      expect(creditSize(value)).toBe(JSON.stringify(value).length)
    }
  })

  it("leaves out properties JSON leaves out", () => {
    expect(creditSize({ a: 1, skipped: undefined })).toBe(
      JSON.stringify({ a: 1 }).length,
    )
  })

  it("counts the bytes inside a value as they are, whatever their view", () => {
    const buffer = new ArrayBuffer(100)
    expect(creditSize(buffer)).toBe(100)
    expect(creditSize(new Uint8Array(buffer, 10, 30))).toBe(30)
    expect(creditSize({ data: new Uint8Array(5) })).toBe(
      JSON.stringify({ data: 0 }).length - 1 + 5,
    )
    expect(creditSize([new ArrayBuffer(7), new ArrayBuffer(3)])).toBe(
      2 + 1 + 10,
    )
  })

  it("gives a value a type mapper writes a small fixed size", () => {
    expect(creditSize(new Date(0))).toBe(16)
    expect(creditSize({ at: new Date(0) })).toBe(
      JSON.stringify({ at: 0 }).length - 1 + 16,
    )
  })
})
