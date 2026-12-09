import { EventDispatcher } from "@tioniq/eventiq"
import { ConnectionClosedException, RpcException } from "@tioniq/json-rpc"
import {
  type BinaryChannel,
  Peer,
  type TextChannel,
  initPeer,
  splitDuplexChannel,
} from "../src"
import { contract, notification, request } from "../src"
import { bytes, flush, recordingLogger, toArray } from "./helpers"
import { memoryPair, peerPair } from "./peers"

describe("requests", () => {
  it("sends params and resolves with the result", async () => {
    const { a, b } = peerPair()
    b.handle("sum", (p: { x: number; y: number }) => p.x + p.y)
    expect(await a.request("sum", { x: 2, y: 3 })).toBe(5)
  })

  it("gives the handler a context with the peer, the method and a signal", async () => {
    const { a, b } = peerPair()
    let seen: { peer: Peer; method: string; aborted: boolean } | undefined
    b.handle("who", (_p, context) => {
      seen = {
        peer: context.peer,
        method: context.method,
        aborted: context.signal.aborted,
      }
      return context.peer.id
    })
    expect(await a.request("who", {})).toBe(b.id)
    expect(seen).toEqual({ peer: b, method: "who", aborted: false })
  })

  it("aborts the handler's signal when the peer closes", async () => {
    const { a, b, channelA } = peerPair()
    let signal: AbortSignal | undefined
    b.handle("wait", (_p, context) => {
      signal = context.signal
      return new Promise(() => {})
    })
    const result = a.request("wait", {})
    await flush()
    channelA.close()
    await expect(result).rejects.toBeInstanceOf(ConnectionClosedException)
    expect(signal?.aborted).toBe(true)
  })

  it("rejects with the signal's reason when aborted, and has no timeout of its own", async () => {
    const { a, b } = peerPair()
    b.handle("never", () => new Promise(() => {}))
    const controller = new AbortController()
    const result = a.request("never", {}, { signal: controller.signal })
    await flush()
    controller.abort(new Error("stop"))
    await expect(result).rejects.toThrow("stop")
    await expect(
      a.request("never", {}, { signal: AbortSignal.abort("gone") }),
    ).rejects.toBe("gone")
  })

  it("rejects with an RpcException carrying the remote code, message and decoded data", async () => {
    const { a, b } = peerPair()
    b.handle("fail", () => {
      throw new RpcException({
        code: 4001,
        message: "Denied",
        data: { at: new Date(5) },
      })
    })
    const error = await a.request("fail", {}).catch((e) => e)
    expect(error).toBeInstanceOf(RpcException)
    expect(error).toMatchObject({
      code: 4001,
      message: "Denied",
      data: { at: new Date(5) },
    })
  })

  it("answers a throw of a plain RPC error object with that error", async () => {
    const { a, b } = peerPair()
    b.handle("fail", () => {
      throw { code: 7, message: "Seven" }
    })
    await expect(a.request("fail", {})).rejects.toMatchObject({
      code: 7,
      message: "Seven",
    })
    b.handle("fail2", () => Promise.reject("text"))
    await expect(a.request("fail2", {})).rejects.toMatchObject({
      code: -32000,
      message: "text",
    })
    b.handle("fail3", () => Promise.reject(new Error("")))
    await expect(a.request("fail3", {})).rejects.toMatchObject({
      code: -32000,
      message: "Server error",
    })
  })

  it("rejects with ConnectionClosedException on a closed peer", async () => {
    const { a, channelA } = peerPair()
    channelA.close()
    await flush()
    await expect(a.request("x", {})).rejects.toBeInstanceOf(
      ConnectionClosedException,
    )
    await expect(a.notify("x", {})).rejects.toBeInstanceOf(
      ConnectionClosedException,
    )
    await expect(a.sendError({ code: 1, message: "m" })).rejects.toBeInstanceOf(
      ConnectionClosedException,
    )
  })

  it("serves requests until the registration is disposed", async () => {
    const { a, b } = peerPair()
    const registration = b.handle("ping", () => "pong")
    expect(await a.request("ping")).toBe("pong")
    registration.dispose()
    await expect(a.request("ping")).rejects.toMatchObject({ code: -32601 })
  })

  it("keeps the aliases sendRequest, sendNotification and setRequestHandler", async () => {
    const { a, b } = peerPair()
    b.setRequestHandler("echo", (request) => request)
    expect(await a.sendRequest("echo", { v: 1 })).toEqual({ v: 1 })
    const received: unknown[] = []
    b.onNotification("note", (n) => received.push(n))
    await a.sendNotification("note", { n: 2 })
    await flush()
    expect(received).toEqual([{ n: 2 }])
  })
})

describe("type mappers", () => {
  it("decodes asynchronously without reordering the messages that follow", async () => {
    const { a, b } = peerPair()
    for (const peer of [a, b]) {
      peer.setTypeMapper("slow", {
        canSerialize: (v): v is { slow: number } =>
          typeof v === "object" && v !== null && "slow" in v,
        serialize: (v: { slow: number }) => v.slow,
        deserialize: (v: number) =>
          new Promise((r) => setTimeout(() => r({ slow: v }), 5)),
      })
    }
    const received: unknown[] = []
    b.onNotification("n", (p) => received.push(p))
    await a.notify("n", { v: { slow: 1 } })
    await a.notify("n", { v: 2 })
    await a.notify("n", { v: { slow: 3 } })
    await new Promise((r) => setTimeout(r, 50))
    expect(received).toEqual([{ v: { slow: 1 } }, { v: 2 }, { v: { slow: 3 } }])
  })

  it("refuses reserved type names", () => {
    const { a } = peerPair()
    const mapper = {
      canSerialize: (_v: unknown): _v is never => false,
      serialize: () => null,
      deserialize: () => null as never,
    }
    for (const name of [
      "binary",
      "error",
      "request",
      "response",
      "notification",
      "id",
      "method",
      "func",
    ]) {
      expect(() => a.setTypeMapper(name, mapper)).toThrow(TypeError)
    }
    expect(() => a.setTypeMapper("file", mapper)).not.toThrow()
  })

  it("logs a value of an unknown type and passes it through", async () => {
    const { logger, errors } = recordingLogger()
    const { a, b } = peerPair(undefined, { logger })
    const received: unknown[] = []
    b.onNotification("n", (p) => received.push(p))
    await a.notify("n", { f: { __jsrType: "file", __jsrData: 1 } })
    await flush()
    expect(received).toEqual([{ f: { __jsrType: "file", __jsrData: 1 } }])
    expect(errors).toContainEqual(["No type mapper found for type", "file"])
  })
})

describe("callbacks", () => {
  it("are called across the connection and released with releaseCallback", async () => {
    const { a, b } = peerPair()
    let remote: ((v: unknown) => Promise<void>) | undefined
    b.handle("watch", (p: { on: (v: unknown) => Promise<void> }) => {
      remote = p.on
      return {}
    })
    const values: unknown[] = []
    const on = (v: unknown) => values.push(v)
    await a.request("watch", { on })
    expect(a.callbackCount).toBe(1)
    await remote?.({ n: 1 })
    await remote?.(bytes(1, 2))
    await flush()
    expect(values[0]).toEqual({ n: 1 })
    expect(toArray(values[1] as ArrayBuffer)).toEqual([1, 2])
    expect(a.releaseCallback(on)).toBe(1)
    expect(a.callbackCount).toBe(0)
    await remote?.({ n: 2 })
    await flush()
    expect(values).toHaveLength(2)
    expect(a.releaseCallback(on)).toBe(0)
  })

  it("registers a callback once per time it is sent", async () => {
    const { a, b } = peerPair()
    b.handle("watch", () => ({}))
    const on = () => {}
    await a.request("watch", { on })
    await a.request("watch", { list: [on, on] })
    expect(a.callbackCount).toBe(3)
    expect(a.releaseCallback(on)).toBe(3)
  })

  it("are all released when the peer closes, and calling a remote one then does nothing", async () => {
    const { a, b, channelA } = peerPair()
    let remote: ((v: unknown) => Promise<void>) | undefined
    b.handle("watch", (p: { on: (v: unknown) => Promise<void> }) => {
      remote = p.on
      return {}
    })
    await a.request("watch", { on: () => {}, again: () => {} })
    expect(a.callbackCount).toBe(2)
    channelA.close()
    await flush()
    expect(a.callbackCount).toBe(0)
    await expect(remote?.({})).resolves.toBeUndefined()
  })
})

describe("binary values in requests", () => {
  it("carries bytes as params and as the result on the binary channel", async () => {
    const { a, b, channelA, channelB } = peerPair()
    b.handle("invert", (p: ArrayBuffer) =>
      new Uint8Array(p).map((v) => 255 - v),
    )
    const result = await a.request<ArrayBuffer>(
      "invert",
      new Uint8Array([0, 1, 255]),
    )
    expect(result).toBeInstanceOf(ArrayBuffer)
    expect(toArray(result)).toEqual([255, 254, 0])
    const request = channelA
      .sentText()
      .find((m) => (m as { method?: string }).method === "invert")
    expect(request).toMatchObject({
      params: { __jsrType: "binary", __jsrData: { ref: 1 } },
    })
    expect(channelB.sentText()).toContainEqual(
      expect.objectContaining({
        result: { __jsrType: "binary", __jsrData: { ref: 1 } },
      }),
    )
    expect(channelA.sent.filter((m) => typeof m !== "string")).toHaveLength(1)
  })

  it("carries bytes nested inside params and results", async () => {
    const { a, b } = peerPair()
    b.handle("shot", (p: { png: ArrayBuffer; list: ArrayBuffer[] }) => ({
      name: "s.png",
      size: p.png.byteLength + p.list.length,
      data: new Uint8Array([7, 7]),
    }))
    const result = (await a.request("shot", {
      png: bytes(1, 2, 3),
      list: [bytes(4)],
    })) as { name: string; size: number; data: ArrayBuffer }
    expect(result.name).toBe("s.png")
    expect(result.size).toBe(4)
    expect(toArray(result.data)).toEqual([7, 7])
  })

  it("waits for a frame that arrives after its message", async () => {
    const [ta, tb] = memoryPair()
    const [ba, bb] = memoryPair()
    const text = (c: typeof ta) => splitDuplexChannel(c)[0]
    const binary = (c: typeof ta) => splitDuplexChannel(c)[1]
    const a = new Peer(text(ta), binary(ba))
    const b = new Peer(text(tb), binary(bb))
    b.handle("size", (p: { data: ArrayBuffer }) => p.data.byteLength)
    ba.hold()
    const result = a.request("size", { data: bytes(1, 2, 3, 4) })
    await flush()
    ba.release()
    expect(await result).toBe(4)
  })

  it("drops frames whose message was never decoded", async () => {
    const { a, b } = peerPair()
    b.handle("size", (p: { data: ArrayBuffer }) => p.data.byteLength)
    await expect(
      a.request("unknown", { data: bytes(1) }),
    ).rejects.toMatchObject({
      code: -32601,
    })
    expect(await a.request("size", { data: bytes(1, 2) })).toBe(2)
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((b as any)._references.pending).toBe(0)
  })

  it("fails without a binary channel", async () => {
    const [channel] = memoryPair()
    const peer = new Peer(splitDuplexChannel(channel)[0])
    await expect(peer.request("x", bytes(1))).rejects.toThrow(/binary channel/)
    await expect(peer.sendBinary("x", bytes(1))).rejects.toThrow(
      /binary channel/,
    )
  })
})

describe("binary notifications", () => {
  it("delivers binary notifications to onNotification and onBinary", async () => {
    const { a, b } = peerPair()
    const all: unknown[] = []
    const binaryOnly: number[][] = []
    b.onNotification("video", (v) => all.push(v))
    b.onBinary("video").subscribe((v) => binaryOnly.push(toArray(v)))
    await a.notify("video", { json: true })
    await a.sendBinary("video", new Uint8Array([1, 2]))
    await a.sendBinary("video", new Blob([new Uint8Array([3])]))
    await new Promise((r) => setTimeout(r, 10))
    expect(all[0]).toEqual({ json: true })
    expect(binaryOnly).toEqual([[1, 2], [3]])
  })

  it("keeps the order of text and binary messages on one channel", async () => {
    const { a, b } = peerPair()
    const order: string[] = []
    b.onNotification("m", (v) =>
      order.push(v instanceof ArrayBuffer ? "binary" : "text"),
    )
    await a.notify("m", {})
    await a.notify("m", bytes(1))
    await a.notify("m", {})
    await a.notify("m", bytes(2))
    await flush()
    expect(order).toEqual(["text", "binary", "text", "binary"])
  })

  it("keeps delivering after a listener throws", async () => {
    const { logger, errors } = recordingLogger()
    const { a, b } = peerPair(undefined, { logger })
    const received: number[] = []
    b.onNotification("video", (data) => {
      const first = toArray(data as ArrayBuffer)[0]
      received.push(first)
      if (first === 1) {
        throw new RangeError("listener failed")
      }
    })
    await a.notify("video", bytes(1))
    await a.notify("video", bytes(2))
    await a.notify("video", bytes(3))
    await flush()
    expect(received).toEqual([1, 2, 3])
    expect(errors.length).toBeGreaterThan(0)
  })
})

describe("notifications", () => {
  it("delivers again after the last listener left and a new one subscribed", async () => {
    const { a, b } = peerPair()
    const received: unknown[] = []
    const first = b.onNotification("note", (n) => received.push(["first", n]))
    await a.notify("note", 1)
    await flush()
    first.dispose()
    await a.notify("note", 2)
    await flush()
    b.onNotification("note", (n) => received.push(["second", n]))
    await a.notify("note", 3)
    await flush()
    expect(received).toEqual([
      ["first", 1],
      ["second", 3],
    ])
  })

  it("logs a notification or an error the channel fails to send instead of rejecting", async () => {
    const [channel] = memoryPair()
    const { logger, errors } = recordingLogger()
    const peer = Peer.fromDuplex(channel, { logger })
    channel.send = () => Promise.reject(new Error("send failed"))
    await expect(peer.notify("note", { x: 1 })).resolves.toBeUndefined()
    await expect(
      peer.sendError({ code: -32000, message: "Lost" }),
    ).resolves.toBeUndefined()
    await flush()
    const failures = errors.filter((args) =>
      args.some(
        (arg) =>
          typeof arg === "object" &&
          arg !== null &&
          Object.values(arg).some(
            (v) => v instanceof Error && v.message === "send failed",
          ),
      ),
    )
    expect(failures).toHaveLength(2)
  })
})

describe("interface client", () => {
  interface Device {
    tap(p: { x: number }): Promise<string>
    reset(): Promise<void>
  }

  it("calls a request per member", async () => {
    const { a, b } = peerPair()
    b.handle("tap", (p: { x: number }) => `tap ${p.x}`)
    b.handle("reset", () => {})
    const device = a.client<Device>()
    expect(await device.tap({ x: 3 })).toBe("tap 3")
    expect(await device.reset()).toBeNull()
    expect(device.tap).toBe(device.tap)
  })

  it("does not turn probed members into requests", async () => {
    const { a, channelA } = peerPair()
    const device = a.client<Device>() as unknown as Record<
      string | symbol,
      unknown
    >
    for (const name of [
      "then",
      "catch",
      "finally",
      "toJSON",
      "toString",
      "valueOf",
      "constructor",
      "inspect",
      "$$typeof",
      "asymmetricMatch",
      "hasOwnProperty",
      "__proto__",
    ]) {
      expect(device[name]).toBeUndefined()
    }
    expect(device[Symbol.iterator]).toBeUndefined()
    expect(device[Symbol.toPrimitive]).toBeUndefined()
    expect(await Promise.resolve(device)).toBe(device)
    expect(JSON.stringify(device)).toBe("{}")
    expect(String(Object.keys(device))).toBe("")
    await flush()
    expect(channelA.sent).toEqual([])
  })
})

describe("expose with a contract", () => {
  it("refuses an implementation without a function the contract needs", () => {
    const { b } = peerPair()
    const Api = contract({ requests: { ping: request() } })
    expect(() => b.expose(Api, {} as never)).toThrow(/no function "ping"/)
  })

  it("logs a notification handler that rejects", async () => {
    const { logger, errors } = recordingLogger()
    const { a, b } = peerPair(undefined, { logger })
    const Api = contract({ notifications: { touch: notification() } })
    b.expose(Api, { touch: () => Promise.reject(new Error("bad touch")) })
    await a.notify("touch")
    await flush()
    expect(errors).toContainEqual([
      "Notification handler failed",
      new Error("bad touch"),
    ])
  })
})

describe("expose without a contract", () => {
  it("serves the methods of a class, skipping _private, accessors and base classes", async () => {
    class Base {
      inherited() {
        return "base"
      }
    }
    class Device extends Base {
      private readonly prefix = "tap"

      tap(p: { x: number }, context: { method: string }) {
        return `${this.prefix} ${p.x} ${context.method}`
      }

      _internal() {
        return "no"
      }

      get value() {
        return 1
      }
    }
    const { a, b } = peerPair()
    b.expose(new Device())
    expect(await a.request("tap", { x: 1 })).toBe("tap 1 tap")
    await expect(a.request("_internal")).rejects.toMatchObject({ code: -32601 })
    await expect(a.request("inherited")).rejects.toMatchObject({ code: -32601 })
    await expect(a.request("value")).rejects.toMatchObject({ code: -32601 })
    await expect(a.request("constructor")).rejects.toMatchObject({
      code: -32601,
    })
  })

  it("serves the own functions of a plain object, not Object.prototype", async () => {
    const { a, b } = peerPair()
    const registration = b.expose({ ping: () => "pong" })
    expect(await a.request("ping")).toBe("pong")
    await expect(a.request("toString")).rejects.toMatchObject({ code: -32601 })
    registration.dispose()
    await expect(a.request("ping")).rejects.toMatchObject({ code: -32601 })
  })
})

describe("lifecycle", () => {
  it("has state connecting, open and closed, and onClose with the close code", async () => {
    const [channel, other] = memoryPair()
    channel.isOpen = false
    const peer = Peer.fromDuplex(channel)
    expect(peer.state.value).toBe("connecting")
    channel.isOpen = true
    channel.onOpen.dispatch()
    expect(peer.state.value).toBe("open")
    const events: unknown[] = []
    peer.onClose.subscribe((e) => events.push(e))
    other.close(4000, "bye")
    await flush()
    expect(peer.state.value).toBe("closed")
    expect(peer.closed).toBe(true)
    expect(events).toEqual([{ code: 4000, reason: "bye" }])
  })

  it("close passes the code and reason to the channel", async () => {
    const { a, b } = peerPair()
    const events: unknown[] = []
    b.onClose.subscribe((e) => events.push(e))
    a.close(4001, "done")
    await flush()
    expect(events).toEqual([{ code: 4001, reason: "done" }])
  })

  it("dispose closes the peer without the channel and rejects pending requests", async () => {
    const { a, b } = peerPair()
    b.handle("wait", () => new Promise(() => {}))
    const result = a.request("wait")
    await flush()
    const closes: unknown[] = []
    a.onClose.subscribe((e) => closes.push(e))
    a.dispose()
    await expect(result).rejects.toBeInstanceOf(ConnectionClosedException)
    expect(closes).toEqual([{}])
    expect(a.state.value).toBe("closed")
    a.dispose()
  })

  it("exposes the underlying JSON-RPC peer", () => {
    const { a } = peerPair()
    expect(a.rpc.id).toBe(a.id)
  })

  it("initPeer takes two channels, an id and a logger", async () => {
    const [ca, cb] = memoryPair()
    const a = initPeer(splitDuplexChannel(ca), "peer-a")
    const b = initPeer(splitDuplexChannel(cb))
    expect(a.id).toBe("peer-a")
    b.handle("x", () => 1)
    expect(await a.request("x")).toBe(1)
  })
})

describe("channel adapters", () => {
  class FakeSocket {
    binaryType = "blob"
    readyState = 1
    bufferedAmount = 0
    sent: unknown[] = []
    readonly listeners = new Map<string, ((event: unknown) => void)[]>()

    addEventListener(type: string, listener: (event: unknown) => void) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener])
    }

    emit(type: string, event: unknown) {
      for (const listener of this.listeners.get(type) ?? []) {
        listener(event)
      }
    }

    send(data: unknown) {
      this.sent.push(data)
    }

    closed: unknown[] = []

    close(code?: number, reason?: string) {
      this.closed.push([code, reason])
    }
  }

  it("adapts a WebSocket: arraybuffer binaries, text and binary messages, close code", async () => {
    const socket = new FakeSocket()
    const peer = Peer.fromWebSocket(socket)
    expect(socket.binaryType).toBe("arraybuffer")
    expect(socket.listeners.get("error")).toHaveLength(1)
    const notes: unknown[] = []
    peer.onNotification("n", (v) => notes.push(v))
    socket.emit("message", { data: '{"method":"n","params":{"a":1}}' })
    socket.emit("message", { data: new TextEncoder().encode("n\n\u0001") })
    socket.emit("message", {
      data: new TextEncoder().encode("n\n\u0002").buffer,
    })
    socket.emit("message", {
      data: new Blob([new TextEncoder().encode("n\n\u0003")]),
    })
    await new Promise((r) => setTimeout(r, 10))
    expect(notes[0]).toEqual({ a: 1 })
    expect(notes.slice(1).map((v) => toArray(v as ArrayBuffer))).toEqual([
      [1],
      [2],
      [3],
    ])
    await peer.notify("out", { b: 2 })
    await peer.sendBinary("bin", bytes(9))
    expect(socket.sent[0]).toBe(
      '{"method":"out","params":{"b":2},"jsonrpc":"2.0"}',
    )
    expect(toArray(socket.sent[1] as ArrayBuffer)).toEqual([
      ...new TextEncoder().encode("bin\n"),
      9,
    ])
    peer.close(4002, "x")
    expect(socket.closed).toEqual([[4002, "x"]])
    const closes: unknown[] = []
    peer.onClose.subscribe((e) => closes.push(e))
    socket.emit("close", { code: 1001, reason: "away" })
    socket.emit("close", { code: 1001, reason: "away" })
    expect(closes).toEqual([{ code: 1001, reason: "away" }])
  })

  it("adapts a WebSocket that is still connecting", () => {
    const socket = new FakeSocket()
    socket.readyState = 0
    const peer = Peer.fromWebSocket(socket)
    expect(peer.state.value).toBe("connecting")
    socket.readyState = 1
    socket.emit("open", {})
    expect(peer.state.value).toBe("open")
  })

  it("closes a WebSocket peer whose socket closes before it ever opened", async () => {
    const socket = new FakeSocket()
    socket.readyState = 0
    const peer = Peer.fromWebSocket(socket)
    const closes: unknown[] = []
    peer.onClose.subscribe((e) => closes.push(e))
    socket.readyState = 3
    socket.emit("close", { code: 1006, reason: "" })
    expect(peer.state.value).toBe("closed")
    expect(peer.closed).toBe(true)
    expect(closes).toEqual([{ code: 1006, reason: "" }])
    await expect(peer.request("ping")).rejects.toBeInstanceOf(
      ConnectionClosedException,
    )
  })

  it("adapts an RTCDataChannel", async () => {
    const channel = Object.assign(new FakeSocket(), { readyState: "open" })
    const peer = Peer.fromDataChannel(channel as never)
    expect(channel.binaryType).toBe("arraybuffer")
    expect(peer.state.value).toBe("open")
    await peer.notify("n", {})
    expect(channel.sent).toHaveLength(1)
    peer.close()
    expect(channel.closed).toEqual([[undefined, undefined]])
    channel.emit("close", {})
    expect(peer.closed).toBe(true)
  })

  it("works over two separate channels with callback-free shapes", async () => {
    const make = (): [
      TextChannel,
      BinaryChannel,
      EventDispatcher<string>,
      EventDispatcher<ArrayBufferLike>,
    ] => {
      const text = new EventDispatcher<string>()
      const binary = new EventDispatcher<ArrayBufferLike>()
      return [
        { onMessage: text, send: () => {} },
        { onMessage: binary, send: () => {} },
        text,
        binary,
      ]
    }
    const [text, binary, textIn, binaryIn] = make()
    const peer = Peer.fromChannels([text, binary])
    const received: unknown[] = []
    peer.onNotification("n", (v) => received.push(v))
    textIn.dispatch('{"method":"n","params":{}}')
    binaryIn.dispatch(new TextEncoder().encode("n\nx").buffer)
    await flush()
    expect(received).toHaveLength(2)
  })
})
