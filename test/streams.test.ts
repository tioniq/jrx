import { ConnectionClosedException } from "@tioniq/json-rpc"
import {
  stream,
  StreamClosedError,
  type StreamContext,
  contract,
  event,
  method,
  type,
} from "../src"
import { decodeBinaryFrame } from "../src/binary"
import { decodeStreamEventPayload } from "../src/binary"
import { bytes, flush, toArray } from "./helpers"
import { type MemoryChannel, peerPair } from "./peers"

const Video = stream({
  params: type<{ fps: number }>(),
  methods: {
    start: method<{ at: number }, string>(),
    slow: method<void, string>(),
  },
  events: {
    data: event<string>(),
    init: event<{ width: number }>({ sticky: true }),
    frame: event<ArrayBuffer>({ binary: true, lossy: true }),
    log: event<string>(),
  },
})

const Api = contract({ streams: { video: Video } })

type VideoContext = StreamContext<typeof Video>

/** Every jrx protocol message a channel sent, by method */
function protocol(channel: MemoryChannel, name: string): unknown[] {
  return channel
    .sentText()
    .filter((m) => (m as { method?: string }).method === name)
    .map((m) => (m as { params: unknown }).params)
}

function serve(
  peer: ReturnType<typeof peerPair>["b"],
  hooks: {
    open?: (params: { fps: number }, s: VideoContext) => void
    dispose?: () => void
    subscribed?: (event: string) => void
    unsubscribed?: (event: string) => void
    slow?: () => Promise<string>
  } = {},
) {
  const contexts: VideoContext[] = []
  peer.expose(Api, {
    video: (params, s) => {
      contexts.push(s)
      hooks.open?.(params, s)
      return {
        start: ({ at }) => `started ${at}`,
        slow: () => hooks.slow?.() ?? new Promise<string>(() => {}),
        subscribed: hooks.subscribed,
        unsubscribed: hooks.unsubscribed,
        dispose: hooks.dispose,
      }
    },
  })
  return contexts
}

describe("stream lifecycle", () => {
  it("opens, calls methods, closes; state goes open, closing, closed", async () => {
    const { a, b } = peerPair()
    let disposed = 0
    serve(b, { dispose: () => disposed++ })
    const video = await a.client(Api).video({ fps: 30 })
    const states: string[] = [video.state.value]
    video.state.subscribe((s) => states.push(s))
    expect(video.alive).toBe(true)
    expect(await video.start({ at: 1 })).toBe("started 1")
    video.close(4000, "done")
    expect(video.state.value).toBe("closing")
    video.close()
    expect(await video.closed).toEqual({ code: 4000, reason: "done" })
    expect(video.alive).toBe(false)
    expect(states).toEqual(["open", "open", "closing", "closed"])
    expect(disposed).toBe(1)
    video.close()
    video.dispose()
    expect(disposed).toBe(1)
  })

  it("rejects a method call on a closed stream", async () => {
    const { a, b } = peerPair()
    serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.dispose()
    await video.closed
    await expect(video.start({ at: 1 })).rejects.toBeInstanceOf(
      StreamClosedError,
    )
  })

  it("rejects a method call in flight when the stream closes", async () => {
    const { a, b } = peerPair()
    serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    const call = video.slow()
    await flush()
    video.close()
    await expect(call).rejects.toBeInstanceOf(StreamClosedError)
  })

  it("aborts the server's signals when the stream closes", async () => {
    const { a, b } = peerPair()
    let methodSignal: AbortSignal | undefined
    let openSignal: AbortSignal | undefined
    b.handleStream(
      "video",
      (_params, s, context) => {
        openSignal = context.signal
        expect(s.signal).toBe(context.signal)
        return {
          start: (_p, c) => {
            methodSignal = c.signal
            return "ok"
          },
          slow: () => "",
        }
      },
      Video,
    )
    const video = await a.client(Api).video({ fps: 1 })
    await video.start({ at: 1 })
    expect(openSignal?.aborted).toBe(false)
    video.close()
    await video.closed
    expect(openSignal?.aborted).toBe(true)
    expect(methodSignal).toBe(openSignal)
  })

  it("closes when the server closes it, with the server's code and reason", async () => {
    const { a, b, channelA } = peerPair()
    let disposed = 0
    const contexts = serve(b, { dispose: () => disposed++ })
    const video = await a.client(Api).video({ fps: 1 })
    const data: string[] = []
    video.onData.subscribe((v) => data.push(v))
    await flush()
    const closes: unknown[] = []
    video.onClose.subscribe((e) => closes.push(e))
    contexts[0].close(4100, "ended")
    expect(contexts[0].closed).toBe(true)
    expect(await video.closed).toEqual({ code: 4100, reason: "ended" })
    expect(closes).toEqual([{ code: 4100, reason: "ended" }])
    expect(disposed).toBe(1)
    expect(
      (video.onData as unknown as { hasSubscribers: boolean }).hasSubscribers,
    ).toBe(false)
    expect(await contexts[0].emit("data", "late")).toBe(false)
    await flush()
    expect(data).toEqual([])
    expect(protocol(channelA, "$stream.unsubscribe")).toEqual([])
  })

  it("closes every stream with code 1006 when the connection closes, without unsubscribing", async () => {
    const { a, b, channelA } = peerPair()
    let disposed = 0
    serve(b, { dispose: () => disposed++ })
    const one = await a.client(Api).video({ fps: 1 })
    const two = await a.client(Api).video({ fps: 2 })
    const subscription = one.onData.subscribe(() => {})
    await flush()
    const call = one.slow()
    channelA.close()
    expect(await one.closed).toEqual({
      code: 1006,
      reason: "connection closed",
    })
    expect(await two.closed).toEqual({
      code: 1006,
      reason: "connection closed",
    })
    await expect(call).rejects.toBeDefined()
    await flush()
    expect(disposed).toBe(2)
    subscription.dispose()
    expect(protocol(channelA, "$stream.unsubscribe")).toEqual([])
  })

  it("fails to open when the handler throws, and leaves nothing behind", async () => {
    const { a, b } = peerPair()
    b.handleStream("video", () => {
      throw new Error("no camera")
    })
    await expect(a.openStream("video", {})).rejects.toMatchObject({
      code: -32000,
      message: "no camera",
    })
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((a as any)._opened.size).toBe(0)
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((b as any)._accepted.size).toBe(0)
  })

  it("fails to open an unknown stream with -32601", async () => {
    const { a } = peerPair()
    await expect(a.openStream("nope")).rejects.toMatchObject({ code: -32601 })
  })

  it("rejects the open when the connection closes while opening", async () => {
    const { a, b, channelA } = peerPair()
    b.handleStream("video", () => new Promise<never>(() => {}))
    const opening = a.openStream("video")
    await flush()
    channelA.close()
    await expect(opening).rejects.toBeInstanceOf(ConnectionClosedException)
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((a as any)._opened.size).toBe(0)
  })

  it("is aborted while opening: rejects, tells the server, and the server disposes it", async () => {
    const { a, b, channelA } = peerPair()
    let release: (() => void) | undefined
    let disposed = 0
    b.handleStream("video", async () => {
      await new Promise<void>((r) => {
        release = r
      })
      return { dispose: () => disposed++ }
    })
    const controller = new AbortController()
    const opening = a.openStream("video", {}, { signal: controller.signal })
    await flush()
    controller.abort(new Error("cancelled"))
    await expect(opening).rejects.toThrow("cancelled")
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((a as any)._opened.size).toBe(0)
    await flush()
    expect(protocol(channelA, "$stream.close")).toEqual([
      { id: 1, code: 1000, reason: "aborted" },
    ])
    release?.()
    await flush()
    expect(disposed).toBe(1)
    // biome-ignore lint/suspicious/noExplicitAny: inspecting internals
    expect((b as any)._accepted.size).toBe(0)
  })

  it("does not open with an already aborted signal", async () => {
    const { a, b, channelA } = peerPair()
    serve(b)
    await expect(
      a.client(Api).video({ fps: 1 }, { signal: AbortSignal.abort("no") }),
    ).rejects.toBe("no")
    await flush()
    expect(channelA.sent).toEqual([])
  })

  it("closes when its signal aborts after it opened", async () => {
    const { a, b } = peerPair()
    let disposed = 0
    serve(b, { dispose: () => disposed++ })
    const controller = new AbortController()
    const video = await a
      .client(Api)
      .video({ fps: 1 }, { signal: controller.signal })
    controller.abort()
    expect(await video.closed).toEqual({ code: 1000, reason: "aborted" })
    expect(disposed).toBe(1)
  })

  it("keeps the streams each side opens apart, though their ids are the same", async () => {
    const { a, b } = peerPair()
    serve(a)
    serve(b)
    const fromA = await a.client(Api).video({ fps: 1 })
    const fromB = await b.client(Api).video({ fps: 2 })
    const seenA: { width: number }[] = []
    const seenB: { width: number }[] = []
    fromA.onInit.subscribe((v) => seenA.push(v))
    fromB.onInit.subscribe((v) => seenB.push(v))
    await flush()
    fromA.close()
    await fromA.closed
    expect(fromB.alive).toBe(true)
    expect(await fromB.start({ at: 2 })).toBe("started 2")
  })
})

describe("lazy subscriptions", () => {
  it("subscribes on the first subscriber and unsubscribes after the last", async () => {
    const { a, b, channelA } = peerPair()
    const subscribed: string[] = []
    const unsubscribed: string[] = []
    const contexts = serve(b, {
      subscribed: (e) => subscribed.push(e),
      unsubscribed: (e) => unsubscribed.push(e),
    })
    const video = await a.client(Api).video({ fps: 1 })
    expect(await contexts[0].emit("data", "nobody")).toBe(false)
    const first: string[] = []
    const second: string[] = []
    const s1 = video.onData.subscribe((v) => first.push(v))
    const s2 = video.onData.subscribe((v) => second.push(v))
    await flush()
    expect(protocol(channelA, "$stream.subscribe")).toEqual([
      { id: 1, event: "data" },
    ])
    expect(contexts[0].isSubscribed("data")).toBe(true)
    expect(await contexts[0].emit("data", "one")).toBe(true)
    await flush()
    s1.dispose()
    await flush()
    expect(protocol(channelA, "$stream.unsubscribe")).toEqual([])
    expect(await contexts[0].emit("data", "two")).toBe(true)
    await flush()
    s2.dispose()
    s2.dispose()
    await flush()
    expect(protocol(channelA, "$stream.unsubscribe")).toEqual([
      { id: 1, event: "data" },
    ])
    expect(await contexts[0].emit("data", "three")).toBe(false)
    expect(first).toEqual(["one"])
    expect(second).toEqual(["one", "two"])
    expect(subscribed).toEqual(["data"])
    expect(unsubscribed).toEqual(["data"])
  })

  it("ends subscribed after subscribe, unsubscribe, subscribe in a row", async () => {
    const { a, b, channelA } = peerPair()
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    const received: string[] = []
    video.onData.subscribe(() => {}).dispose()
    video.onData.subscribe((v) => received.push(v))
    await flush()
    expect(
      channelA
        .sentText()
        .map((m) => (m as { method?: string }).method)
        .filter((m) => m?.endsWith("subscribe")),
    ).toEqual(["$stream.subscribe", "$stream.unsubscribe", "$stream.subscribe"])
    expect(contexts[0].isSubscribed("data")).toBe(true)
    expect(await contexts[0].emit("data", "x")).toBe(true)
    await flush()
    expect(received).toEqual(["x"])
  })

  it("replays a sticky value to every new subscription", async () => {
    const { a, b } = peerPair()
    const contexts = serve(b, {
      open: (p, s) => s.emit("init", { width: p.fps * 10 }),
    })
    const video = await a.client(Api).video({ fps: 3 })
    const first: unknown[] = []
    const subscription = video.onInit.subscribe((v) => first.push(v))
    await flush()
    expect(first).toEqual([{ width: 30 }])
    await contexts[0].emit("init", { width: 40 })
    await flush()
    expect(first).toEqual([{ width: 30 }, { width: 40 }])
    subscription.dispose()
    await flush()
    await contexts[0].emit("init", { width: 50 })
    const again: unknown[] = []
    video.onInit.subscribe((v) => again.push(v))
    await flush()
    expect(again).toEqual([{ width: 50 }])
  })

  it("does not replay a non-sticky value", async () => {
    const { a, b } = peerPair()
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    await contexts[0].emit("data", "before")
    const received: string[] = []
    video.onData.subscribe((v) => received.push(v))
    await flush()
    expect(received).toEqual([])
  })

  it("does not subscribe after the stream closed", async () => {
    const { a, b, channelA } = peerPair()
    serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.close()
    await video.closed
    video.onData.subscribe(() => {}).dispose()
    await flush()
    expect(protocol(channelA, "$stream.subscribe")).toEqual([])
  })
})

describe("events", () => {
  it("sends binary events as binary frames with the stream header", async () => {
    const { a, b, channelB } = peerPair()
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    const frames: number[][] = []
    video.onFrame.subscribe((v) => frames.push(toArray(v)))
    await flush()
    expect(await contexts[0].emit("frame", new Uint8Array([1, 2, 3]))).toBe(
      true,
    )
    await flush()
    expect(frames).toEqual([[1, 2, 3]])
    const frame = decodeBinaryFrame(
      channelB.sent.find((m) => typeof m !== "string") as ArrayBuffer,
    )
    expect(frame?.method).toBe("$stream.event")
    const payload = decodeStreamEventPayload(frame?.payload as ArrayBuffer)
    expect(payload).toMatchObject({ streamId: 1, flags: 0, event: "frame" })
  })

  it("rejects a non-binary value for a binary event and an unknown event", async () => {
    const { a, b } = peerPair()
    const contexts = serve(b)
    await a.client(Api).video({ fps: 1 })
    await expect(contexts[0].emit("frame", "text" as never)).rejects.toThrow(
      TypeError,
    )
    await expect(contexts[0].emit("nope" as never, 1 as never)).rejects.toThrow(
      TypeError,
    )
  })

  it("drops lossy events while the channel is congested", async () => {
    const { a, b, channelB } = peerPair(undefined, { lossyThreshold: 100 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    const frames: number[][] = []
    video.onFrame.subscribe((v) => frames.push(toArray(v)))
    await flush()
    channelB.bufferedAmount = 101
    expect(await contexts[0].emit("frame", bytes(1))).toBe(false)
    channelB.bufferedAmount = 100
    expect(await contexts[0].emit("frame", bytes(2))).toBe(true)
    await flush()
    expect(frames).toEqual([[2]])
  })
})

/** The events the opener acknowledged, in all; it may fold several into one `$stream.ack` */
function acknowledged(channel: MemoryChannel): number {
  return (protocol(channel, "$stream.ack") as { events: number }[]).reduce(
    (total, ack) => total + ack.events,
    0,
  )
}

describe("credits", () => {
  it("makes lossless events wait while what went out unacknowledged costs the window", async () => {
    const { a, b, channelA } = peerPair({ streamWindow: 10 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    channelA.hold()
    const received: string[] = []
    video.onLog.subscribe((v) => received.push(v))
    channelA.release()
    await flush()
    channelA.hold()
    // each event costs its JSON's length, 6
    const first = contexts[0].emit("log", "aaaa")
    const second = contexts[0].emit("log", "bbbb")
    const third = contexts[0].emit("log", "cccc")
    let thirdDone = false
    third.then(() => {
      thirdDone = true
    })
    expect(await first).toBe(true)
    expect(await second).toBe(true)
    await flush()
    expect(thirdDone).toBe(false)
    expect(contexts[0].inFlight.events).toBe(2)
    expect(contexts[0].inFlight.bytes).toBe(12)
    channelA.release()
    await flush()
    expect(thirdDone).toBe(true)
    expect(await third).toBe(true)
    await flush()
    expect(received).toEqual(["aaaa", "bbbb", "cccc"])
    expect(acknowledged(channelA)).toBe(3)
    expect(protocol(channelA, "$stream.ack")[0]).toEqual({
      id: 1,
      events: expect.any(Number),
    })
    expect(contexts[0].inFlight).toEqual({ events: 0, bytes: 0, oldestMs: 0 })
  })

  it("acknowledges events nobody listens to", async () => {
    const { a, b, channelA } = peerPair({ streamWindow: 4 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    const subscription = video.onLog.subscribe(() => {})
    await flush()
    const sent = contexts[0].emit("log", "abc")
    subscription.dispose()
    expect(await sent).toBe(true)
    await flush()
    expect(protocol(channelA, "$stream.ack")).toEqual([{ id: 1, events: 1 }])
  })

  it("folds the events that arrive together into one acknowledgement", async () => {
    const { a, b, channelA, channelB } = peerPair({ streamWindow: 1000 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.onLog.subscribe(() => {})
    await flush()
    channelB.hold()
    for (const line of ["a", "b", "c"]) {
      await contexts[0].emit("log", line)
    }
    channelB.release()
    await flush()
    expect(protocol(channelA, "$stream.ack")).toEqual([{ id: 1, events: 3 }])
  })

  it("costs a binary event its bytes", async () => {
    const BinaryLog = stream({
      events: { chunk: event<ArrayBuffer>({ binary: true }) },
    })
    const { a, b, channelA } = peerPair({ streamWindow: 8 })
    let context: StreamContext<typeof BinaryLog> | undefined
    b.handleStream(
      "file",
      (_p, s) => {
        context = s
        return {}
      },
      BinaryLog,
    )
    const file = await a.openStream<typeof BinaryLog>("file")
    file.onChunk.subscribe(() => {})
    await flush()
    channelA.hold()
    await context?.emit("chunk", bytes(1, 2, 3, 4))
    await flush()
    expect(context?.inFlight.bytes).toBe(4)
    channelA.release()
    await flush()
    expect(protocol(channelA, "$stream.ack")).toEqual([{ id: 1, events: 1 }])
    expect(context?.inFlight.bytes).toBe(0)
  })

  it("costs an event the bytes inside its value besides its JSON", async () => {
    const Frames = stream({
      events: { frame: event<{ key: boolean; data: ArrayBuffer }>() },
    })
    const { a, b, channelA } = peerPair({ streamWindow: 8 })
    let context: StreamContext<typeof Frames> | undefined
    b.handleStream(
      "video",
      (_p, s) => {
        context = s
        return {}
      },
      Frames,
    )
    const video = await a.openStream<typeof Frames>("video")
    const received: number[] = []
    video.onFrame.subscribe((frame) => received.push(frame.data.byteLength))
    await flush()
    channelA.hold()
    const first = context?.emit("frame", { key: true, data: bytes(1, 2, 3, 4) })
    const second = context?.emit("frame", { key: false, data: bytes(5, 6) })
    let secondDone = false
    second?.then(() => {
      secondDone = true
    })
    expect(await first).toBe(true)
    await flush()
    expect(secondDone).toBe(false)
    // {"key":true,"data":…}: its JSON's length with the 4 bytes in place of the data
    expect(context?.inFlight.bytes).toBe(24)
    channelA.release()
    await flush()
    expect(await second).toBe(true)
    expect(received).toEqual([4, 2])
  })

  it("says how far behind the opener is: events, bytes and how long the oldest has waited", async () => {
    const { a, b, channelA } = peerPair({ streamWindow: 1000 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.onLog.subscribe(() => {})
    video.onFrame.subscribe(() => {})
    await flush()
    channelA.hold()
    await contexts[0].emit("log", "a")
    await contexts[0].emit("frame", bytes(1, 2, 3))
    await new Promise((resolve) => setTimeout(resolve, 30))
    const behind = contexts[0].inFlight
    expect(behind.events).toBe(2)
    expect(behind.bytes).toBe(3 + 3)
    expect(behind.oldestMs).toBeGreaterThanOrEqual(25)
    channelA.release()
    await flush()
    expect(contexts[0].inFlight).toEqual({ events: 0, bytes: 0, oldestMs: 0 })
  })

  it("lets waiting emits resolve false when the stream closes", async () => {
    const { a, b, channelA } = peerPair({ streamWindow: 2 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.onLog.subscribe(() => {})
    await flush()
    channelA.hold()
    await contexts[0].emit("log", "aa")
    const waiting = contexts[0].emit("log", "bb")
    contexts[0].close()
    expect(await waiting).toBe(false)
  })

  it("does not use credits when the opener's window is 0", async () => {
    const { a, b, channelA } = peerPair({ streamWindow: 0 })
    const contexts = serve(b)
    const video = await a.client(Api).video({ fps: 1 })
    video.onLog.subscribe(() => {})
    await flush()
    channelA.hold()
    for (let i = 0; i < 5; i++) {
      expect(await contexts[0].emit("log", "x".repeat(100))).toBe(true)
    }
    expect(contexts[0].inFlight.events).toBe(0)
    channelA.release()
    await flush()
    expect(protocol(channelA, "$stream.ack")).toEqual([])
  })
})

describe("streams without a contract", () => {
  it("opens by name with a dynamic handle", async () => {
    const { a, b } = peerPair()
    let context: StreamContext | undefined
    b.handleStream("logcat", (params: unknown, s) => {
      context = s
      return {
        filter: (p: unknown) => ({ params, p }),
      }
    })
    const logcat = await a.openStream("logcat", { level: "W" })
    expect(await Promise.resolve(logcat)).toBe(logcat)
    expect(
      await (logcat.filter as (p: unknown) => Promise<unknown>)({ tag: "x" }),
    ).toEqual({
      params: { level: "W" },
      p: { tag: "x" },
    })
    const lines: unknown[] = []
    ;(
      logcat.onLine as { subscribe(f: (v: unknown) => void): unknown }
    ).subscribe((v) => lines.push(v))
    await flush()
    expect(
      await context?.emit("line", { text: "hello", at: new Date(3) }),
    ).toBe(true)
    expect(await context?.emit("raw", bytes(5))).toBe(false)
    await flush()
    expect(lines).toEqual([{ text: "hello", at: new Date(3) }])
    const handle = logcat as unknown as Record<string | symbol, unknown>
    for (const name of [
      "then",
      "toJSON",
      "toString",
      "valueOf",
      "constructor",
      "inspect",
      "$$typeof",
      "asymmetricMatch",
    ]) {
      expect(handle[name]).toBeUndefined()
    }
    expect(handle[Symbol.toStringTag]).toBeUndefined()
    expect(logcat.state.value).toBe("open")
    logcat.close()
    expect((await logcat.closed).code).toBe(1000)
  })

  it("refuses to call hooks, reserved names and Object.prototype members as methods", async () => {
    const { a, b } = peerPair()
    b.handleStream("s", () => ({ ok: () => 1, _hidden: () => 2 }))
    const s = await a.openStream("s")
    expect(await (s.ok as () => Promise<unknown>)()).toBe(1)
    for (const name of [
      "subscribed",
      "unsubscribed",
      "dispose",
      "_hidden",
      "hasOwnProperty",
      "constructor",
      "__proto__",
      "onX",
      "missing",
    ]) {
      await expect(
        a._streamRequest("$stream.method", { id: 1, method: name }),
      ).rejects.toMatchObject({ code: -32601 })
    }
  })

  it("refuses methods outside the contract", async () => {
    const { a, b } = peerPair()
    b.handleStream(
      "video",
      () => ({ start: () => "", slow: () => "", extra: () => "x" }),
      Video,
    )
    const video = (await a.openStream("video")) as unknown as Record<
      string,
      (p?: unknown) => Promise<unknown>
    >
    await expect(video.extra()).rejects.toMatchObject({ code: -32601 })
  })

  it("refuses a malformed open and an id that is already open", async () => {
    const { a, b } = peerPair()
    b.handleStream("s", () => ({}))
    await expect(
      a._streamRequest("$stream.open", { id: "x", name: "s" }),
    ).rejects.toMatchObject({
      code: -32602,
    })
    await a._streamRequest("$stream.open", { id: 5, name: "s" })
    await expect(
      a._streamRequest("$stream.open", { id: 5, name: "s" }),
    ).rejects.toMatchObject({
      code: -32600,
    })
  })

  it("answers -32010 for a method on an unknown stream", async () => {
    const { a } = peerPair()
    await expect(
      a._streamRequest("$stream.method", { id: 99, method: "x" }),
    ).rejects.toMatchObject({ code: -32010 })
  })

  it("stops serving a stream once the registration is disposed", async () => {
    const { a, b } = peerPair()
    const registration = b.handleStream("s", () => ({}))
    await a.openStream("s")
    registration.dispose()
    await expect(a.openStream("s")).rejects.toMatchObject({ code: -32601 })
  })
})
