import { RpcException } from "@tioniq/json-rpc"
import { BufferMapper, Peer, type PeerOptions } from "../src"
import frames from "./fixtures/wire-frames.json"
import { flush, fromHex, hex, toArray } from "./helpers"
import { memoryPair } from "./peers"

type Frame = (typeof frames.frames)[number] & {
  frame?: string
  frameHex?: string
  payloadHex?: string
  method?: string
  generated?: { uuid: string }
}

const golden = new Map<string, Frame>(frames.frames.map((f) => [f.name, f]))
const exact = new Map(frames.exact.map((f) => [f.name, f]))

function goldenFrame(name: string): string {
  const frame = golden.get(name)?.frame
  if (frame === undefined) {
    throw new Error(`No golden frame ${name}`)
  }
  return frame
}

function exactFrame(name: string): string {
  const frame = exact.get(name)?.frame
  if (frame === undefined) {
    throw new Error(`No exact frame ${name}`)
  }
  return frame
}

/**
 * A jrx peer on one end of a memory channel; the test plays the other side with raw frames
 */
function harness(options?: PeerOptions) {
  const [local, remote] = memoryPair()
  const peer = Peer.fromDuplex(local, options)
  return {
    peer,
    deliver: async (frame: string | ArrayBuffer) => {
      remote.send(frame)
      await flush()
    },
    textSent: () =>
      local.sent.filter((m): m is string => typeof m === "string"),
    binarySent: () =>
      local.sent.filter((m) => typeof m !== "string") as ArrayBuffer[],
    lastText: () => {
      const text = local.sent.filter((m): m is string => typeof m === "string")
      return text[text.length - 1]
    },
  }
}

/** A frame as JSON, without the optional `jsonrpc` member */
function parsed(frame: string): unknown {
  const value = JSON.parse(frame)
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    value.jsonrpc = undefined
    return JSON.parse(JSON.stringify(value))
  }
  return value
}

function withId(frame: string, id: unknown): string {
  return JSON.stringify({ ...JSON.parse(frame), id })
}

describe("golden frames", () => {
  it("covers every frame of the manifest", () => {
    expect(Array.from(golden.keys()).sort()).toEqual(
      [
        "batch",
        "binary-no-separator",
        "binary-notification",
        "callback-invocation",
        "error",
        "error-general",
        "error-invalid-params",
        "error-method-not-found",
        "notification",
        "request",
        "request-numeric-id",
        "request-unknown-field",
        "response",
        "response-null-result",
        "response-numeric-id",
        "type-buffer",
        "type-date",
        "type-function",
      ].sort(),
    )
  })

  it("request: sends the same request", async () => {
    const h = harness()
    h.peer.request("tap", { x: 10, y: 20 }).catch(() => {})
    await flush()
    expect(parsed(h.lastText())).toEqual(
      parsed(withId(goldenFrame("request"), 1)),
    )
  })

  it("request, response: serves the golden request and answers with the golden response", async () => {
    const h = harness()
    const received: unknown[] = []
    h.peer.handle("tap", (params) => {
      received.push(params)
      return { ok: true }
    })
    await h.deliver(goldenFrame("request"))
    expect(received).toEqual([{ x: 10, y: 20 }])
    expect(parsed(h.lastText())).toEqual(parsed(goldenFrame("response")))
  })

  it("request-numeric-id, response-numeric-id: answers with the id as it came", async () => {
    const h = harness()
    h.peer.handle("tap", () => ({ ok: true }))
    await h.deliver(goldenFrame("request-numeric-id"))
    expect(parsed(h.lastText())).toEqual(
      parsed(goldenFrame("response-numeric-id")),
    )
  })

  it("request-unknown-field: accepts params with a field it does not know", async () => {
    const h = harness()
    const received: unknown[] = []
    h.peer.handle("tap", (params) => {
      received.push(params)
      return { ok: true }
    })
    await h.deliver(goldenFrame("request-unknown-field"))
    expect(received).toEqual([{ x: 10, y: 20, z: 30 }])
  })

  it("response: completes a request with the golden response (the id echoes the caller's)", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(withId(goldenFrame("response"), 1))
    expect(await result).toEqual({ ok: true })
  })

  it("response-null-result: a null result completes the request", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(withId(goldenFrame("response-null-result"), 1))
    expect(await result).toBeNull()
  })

  it("response-null-result: a handler that returns nothing answers with a null result", async () => {
    const h = harness()
    h.peer.handle("tap", () => {})
    await h.deliver(goldenFrame("request"))
    expect(parsed(h.lastText())).toEqual(
      parsed(goldenFrame("response-null-result")),
    )
  })

  it("error: a failing handler answers -32000 with the error's message", async () => {
    const h = harness()
    h.peer.handle("tap", () => {
      throw new Error("Device is busy")
    })
    await h.deliver(goldenFrame("request"))
    expect(parsed(h.lastText())).toEqual(parsed(goldenFrame("error")))
  })

  it("error: rejects with the golden error", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(withId(goldenFrame("error"), 1))
    const error = await result.catch((e) => e)
    expect(error).toBeInstanceOf(RpcException)
    expect(error).toMatchObject({ code: -32000, message: "Device is busy" })
  })

  it("error-method-not-found: answers a request nobody handles with -32601", async () => {
    const h = harness()
    await h.deliver(goldenFrame("request"))
    expect(parsed(h.lastText())).toEqual(
      parsed(goldenFrame("error-method-not-found")),
    )
  })

  it("error-method-not-found: rejects with -32601", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(withId(goldenFrame("error-method-not-found"), 1))
    await expect(result).rejects.toMatchObject({ code: -32601 })
  })

  it("error-invalid-params: answers -32602 when the params do not decode", async () => {
    const h = harness()
    h.peer.setTypeMapper("broken", {
      canSerialize: (_v): _v is never => false,
      serialize: () => null,
      deserialize: () => {
        throw new Error("bad")
      },
    })
    h.peer.handle("tap", () => ({ ok: true }))
    await h.deliver(
      '{"method":"tap","params":{"p":{"__jsrType":"broken","__jsrData":1}},"id":"1"}',
    )
    expect(parsed(h.lastText())).toEqual(
      parsed(goldenFrame("error-invalid-params")),
    )
  })

  it("error-general: sends and receives an error with a null id", async () => {
    const h = harness()
    await h.peer.sendError({
      code: -32000,
      message: "Device lost",
      data: { reason: "usb" },
    })
    expect(parsed(h.lastText())).toEqual(parsed(goldenFrame("error-general")))
    const errors: unknown[] = []
    h.peer.onGeneralError.subscribe((e) => errors.push(e))
    await h.deliver(goldenFrame("error-general"))
    expect(errors).toEqual([
      { code: -32000, message: "Device lost", data: { reason: "usb" } },
    ])
  })

  it("error-general: accepts an error without the id member", async () => {
    const h = harness()
    const errors: unknown[] = []
    h.peer.onGeneralError.subscribe((e) => errors.push(e))
    const { id: _id, ...withoutId } = JSON.parse(goldenFrame("error-general"))
    await h.deliver(JSON.stringify(withoutId))
    expect(errors).toEqual([
      { code: -32000, message: "Device lost", data: { reason: "usb" } },
    ])
    expect(h.textSent()).toEqual([])
  })

  it("notification: sends and receives a notification", async () => {
    const h = harness()
    await h.peer.notify("screenshotReady", { sessionId: "s-1" })
    expect(parsed(h.lastText())).toEqual(parsed(goldenFrame("notification")))
    const received: unknown[] = []
    h.peer.onNotification("screenshotReady").subscribe((p) => received.push(p))
    await h.deliver(goldenFrame("notification"))
    expect(received).toEqual([{ sessionId: "s-1" }])
  })

  it("batch: handles each message in order and answers nothing", async () => {
    const h = harness()
    const received: unknown[] = []
    h.peer.onNotification("screenshotReady").subscribe((p) => received.push(p))
    await h.deliver(goldenFrame("batch"))
    expect(received).toEqual([{ sessionId: "s-1" }, { sessionId: "s-2" }])
    expect(h.textSent()).toEqual([])
  })

  it("type-date: writes and reads a date inside params", async () => {
    const h = harness()
    h.peer.request("stamp", { at: new Date(1700000000000) }).catch(() => {})
    await flush()
    expect(parsed(h.lastText())).toEqual(
      parsed(withId(goldenFrame("type-date"), 1)),
    )
    const received: unknown[] = []
    h.peer.handle("stamp", (params) => {
      received.push(params)
      return { ok: true }
    })
    await h.deliver(goldenFrame("type-date"))
    expect(received).toEqual([{ at: new Date(1700000000000) }])
  })

  it("type-buffer: with the buffer mapper, writes and reads Base64 bytes", async () => {
    const h = harness()
    h.peer.setTypeMapper("buffer", new BufferMapper())
    h.peer
      .request("blob", { data: new Uint8Array([0, 1, 2, 255]) })
      .catch(() => {})
    await flush()
    expect(parsed(h.lastText())).toEqual(
      parsed(withId(goldenFrame("type-buffer"), 1)),
    )
    const received: { data: Uint8Array }[] = []
    h.peer.handle("blob", (params) => {
      received.push(params as { data: Uint8Array })
      return { ok: true }
    })
    await h.deliver(goldenFrame("type-buffer"))
    expect(Array.from(received[0].data)).toEqual([0, 1, 2, 255])
  })

  it("type-function, callback-invocation: calling a received callback sends func.<uuid>", async () => {
    const h = harness()
    let onPoint: ((p: unknown) => Promise<void>) | undefined
    h.peer.handle("watch", (params) => {
      onPoint = (params as { onPoint: (p: unknown) => Promise<void> }).onPoint
      return { ok: true }
    })
    await h.deliver(goldenFrame("type-function"))
    expect(typeof onPoint).toBe("function")
    await onPoint?.({ x: 3, y: 4 })
    expect(parsed(h.lastText())).toEqual(
      parsed(goldenFrame("callback-invocation")),
    )
  })

  it("type-function, callback-invocation: a sent callback is called by func.<uuid>", async () => {
    const h = harness()
    const points: unknown[] = []
    h.peer
      .request("watch", {
        target: "screen",
        onPoint: (p: unknown) => points.push(p),
      })
      .catch(() => {})
    await flush()
    const sent = JSON.parse(h.lastText())
    const uuid = sent.params.onPoint.__jsrData.uuid
    expect(sent.params.onPoint.__jsrType).toBe("function")
    const generated = golden.get("callback-invocation")?.generated
      ?.uuid as string
    await h.deliver(goldenFrame("callback-invocation").replace(generated, uuid))
    expect(points).toEqual([{ x: 3, y: 4 }])
  })

  it("binary-notification: sends and receives method, 0x0A, payload", async () => {
    const frame = golden.get("binary-notification") as Frame
    const h = harness()
    await h.peer.notify("screenshot", fromHex(frame.payloadHex as string))
    expect(hex(h.binarySent()[0])).toBe(frame.frameHex)
    const received: unknown[] = []
    h.peer.onNotification("screenshot").subscribe((p) => received.push(p))
    await h.deliver(fromHex(frame.frameHex as string))
    expect(received).toHaveLength(1)
    expect(hex(received[0] as ArrayBuffer)).toBe(frame.payloadHex)
  })

  it("binary-no-separator: drops the frame without an answer", async () => {
    const h = harness()
    const received: unknown[] = []
    h.peer.onNotification("screenshot").subscribe((p) => received.push(p))
    await h.deliver(
      fromHex(golden.get("binary-no-separator")?.frameHex as string),
    )
    expect(received).toEqual([])
    expect(h.textSent()).toEqual([])
    expect(h.binarySent()).toEqual([])
  })
})

describe("answers from other implementations", () => {
  it("does not answer a response or an error response to an unknown request", async () => {
    const h = harness()
    await h.deliver(withId(goldenFrame("response"), 99))
    await h.deliver(withId(goldenFrame("error"), 99))
    expect(h.textSent()).toEqual([])
  })

  it("rejects a request answered with a malformed error object with -32603 and the error as data", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(JSON.stringify({ id: 1, error: "boom" }))
    const error = (await result.catch((e) => e)) as RpcException
    expect(error).toBeInstanceOf(RpcException)
    expect(error.toJSON()).toEqual({
      code: -32603,
      message: "Invalid error object",
      data: "boom",
    })
  })

  it("decodes the data of an error that answers a stream method", async () => {
    const h = harness()
    const opening = h.peer.openStream("video")
    await flush()
    await h.deliver(JSON.stringify({ id: 1, result: {} }))
    const stream = (await opening) as unknown as Record<
      string,
      (params?: unknown) => Promise<unknown>
    >
    const call = stream.start({})
    await flush()
    await h.deliver(
      JSON.stringify({
        id: 2,
        error: {
          code: 4001,
          message: "Denied",
          data: { at: { __jsrType: "date", __jsrData: 5 } },
        },
      }),
    )
    const error = (await call.catch((e) => e)) as RpcException
    expect(error).toBeInstanceOf(RpcException)
    expect(error.data).toEqual({ at: new Date(5) })
  })
})

describe("exact frames, byte for byte", () => {
  it("versioned: request, notification, response", async () => {
    const h = harness()
    h.peer.request("tap", { x: 10, y: 20 }).catch(() => {})
    await h.peer.notify("screenshotReady", { sessionId: "s-1" })
    h.peer.handle("tap", () => ({ ok: true }))
    await h.deliver(goldenFrame("request"))
    expect(h.textSent()).toEqual([
      exactFrame("versioned-request"),
      exactFrame("versioned-notification"),
      exactFrame("versioned-response"),
    ])
  })

  it("versioned: dates inside params and arrays", async () => {
    const h = harness()
    const at = new Date(1700000000000)
    h.peer.request("stamp", { at, list: [at] }).catch(() => {})
    await flush()
    expect(h.lastText()).toBe(exactFrame("versioned-type-date"))
  })

  it("versioned: a callback", async () => {
    const h = harness()
    function onPoint(_point: unknown) {}
    h.peer.request("watch", { target: "screen", onPoint }).catch(() => {})
    await flush()
    const sent = h.lastText()
    const uuid = JSON.parse(sent).params.onPoint.__jsrData.uuid
    const expected = exact.get("versioned-type-function")
    expect(sent).toBe(
      exactFrame("versioned-type-function").replace(
        (expected as { generated: { uuid: string } }).generated.uuid,
        uuid,
      ),
    )
  })

  it("versioned: the root value is never mapped and a root array is not walked", async () => {
    const h = harness()
    const at = new Date(1700000000000)
    h.peer.request("at", at).catch(() => {})
    await flush()
    expect(h.lastText()).toBe(exactFrame("versioned-root-date"))
    const h2 = harness()
    h2.peer.request("at", [at]).catch(() => {})
    await flush()
    expect(h2.lastText()).toBe(exactFrame("versioned-root-array"))
  })

  it("versioned: a general error", async () => {
    const h = harness()
    await h.peer.sendError({
      code: -32000,
      message: "Device lost",
      data: { reason: "usb" },
    })
    expect(h.lastText()).toBe(exactFrame("versioned-general-error"))
  })

  it("unversioned: with includeVersion false, request, notification and response", async () => {
    const h = harness({ includeVersion: false })
    h.peer.request("tap", { x: 10, y: 20 }).catch(() => {})
    await h.peer.notify("screenshotReady", { sessionId: "s-1" })
    h.peer.handle("tap", () => ({ ok: true }))
    await h.deliver(goldenFrame("request"))
    expect(h.textSent()).toEqual([
      exactFrame("unversioned-request"),
      exactFrame("unversioned-notification"),
      exactFrame("unversioned-response"),
    ])
  })

  it("unversioned: accepts an answer to a void method that has no result", async () => {
    const h = harness()
    const result = h.peer.request("tap", { x: 10, y: 20 })
    await flush()
    await h.deliver(exactFrame("unversioned-void-response"))
    expect(await result).toBeNull()
  })

  it("binary notifications: views, Buffers and offsets send only their bytes", async () => {
    const h = harness()
    const backing = new Uint8Array([9, 9, 1, 2, 3, 9])
    await h.peer.notify("video", backing.subarray(2, 5))
    await h.peer.notify("video", Buffer.from([4, 5]))
    expect(h.binarySent().map(toArray)).toEqual([
      [...new TextEncoder().encode("video\n"), 1, 2, 3],
      [...new TextEncoder().encode("video\n"), 4, 5],
    ])
  })
})
