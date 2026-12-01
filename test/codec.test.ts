import { BufferMapper, Codec, DateMapper, type TypeMapper } from "../src/codec"

function jsrCodec(): Codec {
  const codec = new Codec()
  codec.setMapper("date", new DateMapper())
  return codec
}

async function encodeJson(codec: Codec, value: unknown): Promise<string> {
  return JSON.stringify(await codec.encode(value))
}

const at = new Date(1700000000000)
const dateJson = '{"__jsrType":"date","__jsrData":1700000000000}'

describe("codec encode", () => {
  it("maps a value inside params", async () => {
    expect(await encodeJson(jsrCodec(), { at })).toBe(`{"at":${dateJson}}`)
  })

  it("maps values nested in objects and arrays", async () => {
    const json = await encodeJson(jsrCodec(), {
      a: { b: [at, { c: at }], d: [[at]] },
    })
    expect(json).toBe(
      `{"a":{"b":[${dateJson},{"c":${dateJson}}],"d":[[${dateJson}]]}}`,
    )
  })

  it("never maps the root value", async () => {
    expect(await encodeJson(jsrCodec(), at)).toBe(JSON.stringify(at))
  })

  it("does not walk a root array", async () => {
    expect(await encodeJson(jsrCodec(), [at, { at }])).toBe(
      JSON.stringify([at, { at }]),
    )
  })

  it("does not change the value it encodes", async () => {
    const params = { at, list: [at], keep: { x: 1 } }
    const encoded = (await jsrCodec().encode(params)) as typeof params
    expect(params.at).toBe(at)
    expect(params.list[0]).toBe(at)
    expect(encoded.keep).toBe(params.keep)
    expect(encoded).not.toBe(params)
  })

  it("returns the same object when nothing is mapped", () => {
    const params = { x: 1, y: [1, 2], z: { w: "a" } }
    expect(jsrCodec().encode(params)).toBe(params)
  })

  it("keeps the prototype of a copied class instance", async () => {
    class Point {
      constructor(
        readonly x: number,
        readonly at: Date,
      ) {}

      toJSON() {
        return { x: this.x, at: this.at, kind: "point" }
      }
    }
    const json = await encodeJson(jsrCodec(), { p: new Point(1, at) })
    expect(json).toBe(`{"p":{"x":1,"at":${dateJson},"kind":"point"}}`)
  })

  it("passes the property name or array index to the mapper", async () => {
    const keys: (string | undefined)[] = []
    const codec = new Codec()
    codec.setMapper("tag", {
      canSerialize: (v): v is Date => v instanceof Date,
      serialize: (_v, key) => {
        keys.push(key)
        return 0
      },
      deserialize: () => at,
    })
    await codec.encode({ first: at, list: [1, at] })
    expect(keys).toEqual(["first", "1"])
  })

  it("tries mappers in registration order and replaces a name in place", async () => {
    const codec = new Codec()
    const any: TypeMapper<object> = {
      canSerialize: (v): v is object => typeof v === "object",
      serialize: () => "any",
      deserialize: (v) => v,
    }
    codec.setMapper("date", new DateMapper())
    codec.setMapper("any", any)
    expect(await encodeJson(codec, { at, o: {} })).toBe(
      `{"at":${dateJson},"o":{"__jsrType":"any","__jsrData":"any"}}`,
    )
  })

  it("runs asynchronous serializers one after another, in walk order", async () => {
    const order: string[] = []
    const codec = new Codec()
    codec.setMapper("slow", {
      canSerialize: (v): v is { id: string } =>
        typeof v === "object" && v !== null && "id" in v,
      serialize: async (v: { id: string }) => {
        order.push(`start ${v.id}`)
        await new Promise((r) => setTimeout(r, v.id === "a" ? 10 : 0))
        order.push(`end ${v.id}`)
        return v.id
      },
      deserialize: (v) => ({ id: v }),
    })
    const json = await encodeJson(codec, { x: { id: "a" }, y: [{ id: "b" }] })
    expect(order).toEqual(["start a", "end a", "start b", "end b"])
    expect(json).toBe(
      '{"x":{"__jsrType":"slow","__jsrData":"a"},"y":[{"__jsrType":"slow","__jsrData":"b"}]}',
    )
  })

  it("omits __jsrData when a mapper returns undefined, as JSON.stringify does", async () => {
    const codec = new Codec()
    codec.setMapper("void", {
      canSerialize: (v): v is Date => v instanceof Date,
      serialize: () => undefined,
      deserialize: () => at,
    })
    expect(await encodeJson(codec, { at })).toBe('{"at":{"__jsrType":"void"}}')
  })
})

describe("codec decode", () => {
  it("replaces typed values in place, at any depth", async () => {
    const value = JSON.parse(
      `{"a":${dateJson},"b":[${dateJson},{"c":[${dateJson}]}]}`,
    )
    const decoded = await jsrCodec().decode(value)
    expect(decoded).toBe(value)
    expect(value.a).toEqual(at)
    expect(value.b[0]).toEqual(at)
    expect(value.b[1].c[0]).toEqual(at)
  })

  it("does not decode the root value or a root array", async () => {
    const root = JSON.parse(dateJson)
    expect(await jsrCodec().decode(root)).toEqual(root)
    const array = JSON.parse(`[${dateJson}]`)
    expect(await jsrCodec().decode(array)).toEqual(JSON.parse(`[${dateJson}]`))
  })

  it("leaves a value of an unknown type and reports it", async () => {
    const unknown: string[] = []
    const codec = new Codec({ onUnknownType: (t) => unknown.push(t) })
    const value = { f: { __jsrType: "file", __jsrData: { uuid: "u" } } }
    await codec.decode(value)
    expect(value.f).toEqual({ __jsrType: "file", __jsrData: { uuid: "u" } })
    expect(unknown).toEqual(["file"])
  })

  it("decodes a null date as undefined", async () => {
    const value = await jsrCodec().decode(
      JSON.parse('{"at":{"__jsrType":"date","__jsrData":null}}'),
    )
    expect(value.at).toBeUndefined()
  })

  it("does not let __proto__ change the prototype of the decoded object", async () => {
    const value = JSON.parse(`{"__proto__":${dateJson}}`)
    await jsrCodec().decode(value)
    expect(Object.getPrototypeOf(value)).toBe(Object.prototype)
    expect(value.__proto__).toEqual(at)
  })

  it("waits for asynchronous deserializers", async () => {
    const codec = new Codec()
    codec.setMapper("later", {
      canSerialize: (_v): _v is never => false,
      serialize: () => null,
      deserialize: async (v: number) => v * 2,
    })
    const value = await codec.decode({
      n: { __jsrType: "later", __jsrData: 21 },
    })
    expect(value).toEqual({ n: 42 })
  })
})

describe("BufferMapper", () => {
  it("writes standard Base64 with padding", async () => {
    const codec = new Codec()
    codec.setMapper("buffer", new BufferMapper())
    expect(
      await encodeJson(codec, { data: new Uint8Array([0, 1, 2, 255]) }),
    ).toBe('{"data":{"__jsrType":"buffer","__jsrData":"AAEC/w=="}}')
  })

  it("reads Base64 back to bytes", async () => {
    const codec = new Codec()
    codec.setMapper("buffer", new BufferMapper())
    const value = await codec.decode({
      data: { __jsrType: "buffer", __jsrData: "AAEC/w==" },
    })
    expect(Array.from(value.data as unknown as Uint8Array)).toEqual([
      0, 1, 2, 255,
    ])
  })

  it("encodes large buffers", () => {
    const data = new Uint8Array(100_000).map((_, i) => i % 256)
    const mapper = new BufferMapper()
    expect(Array.from(mapper.deserialize(mapper.serialize(data)))).toEqual(
      Array.from(data),
    )
  })
})
