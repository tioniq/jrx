import { stream, Peer, contract, event, method, request, type } from "../src"
import { bytes, flush, toArray } from "./helpers"
import { type MemoryChannel, memoryPair } from "./peers"

/**
 * A relay that sits between two peers and forwards frames by method name without knowing jrx,
 * the strictest shape such a relay takes:
 * - a text frame is parsed and rebuilt from maps: `{id, method, params}`, `{id, result}`,
 *   `{id?, error}` or `{method, params}`; `jsonrpc` is dropped, an absent `params` or `result`
 *   becomes `null`, ids keep their JSON type, and keys come out in any order;
 * - a batch is forwarded one message at a time;
 * - a binary frame is forwarded with the same method and payload.
 */
function rebuild(message: Record<string, unknown>): Record<string, unknown> {
  const id = message.id ?? null
  if (message.error != null) {
    const error = message.error as Record<string, unknown>
    const rebuilt: Record<string, unknown> = { error: shuffle(error) }
    if (id !== null) {
      rebuilt.id = id
    }
    return shuffle(rebuilt)
  }
  if ("result" in message) {
    return shuffle({ result: shuffle(message.result ?? null), id })
  }
  if (id === null && typeof message.method === "string") {
    return shuffle({
      params: shuffle(message.params ?? null),
      method: message.method,
    })
  }
  if (typeof message.method === "string") {
    return shuffle({
      params: shuffle(message.params ?? null),
      method: message.method,
      id,
    })
  }
  return shuffle({ result: null, id })
}

/** Reverses the key order of every object, as a stand-in for an unordered map */
function shuffle<T>(value: T): T {
  if (Array.isArray(value)) {
    return value.map(shuffle) as T
  }
  if (typeof value !== "object" || value === null) {
    return value
  }
  const entries = Object.entries(value).reverse()
  return Object.fromEntries(entries.map(([k, v]) => [k, shuffle(v)])) as T
}

function forward(from: MemoryChannel, to: MemoryChannel, log: string[]) {
  from.onMessage.subscribe((frame) => {
    if (typeof frame !== "string") {
      to.send(frame)
      return
    }
    const parsed = JSON.parse(frame)
    for (const message of Array.isArray(parsed) ? parsed : [parsed]) {
      const rebuilt = JSON.stringify(rebuild(message))
      log.push(rebuilt)
      to.send(rebuilt)
    }
  })
}

function viaProxy() {
  const [client, proxyLeft] = memoryPair()
  const [proxyRight, server] = memoryPair()
  const log: string[] = []
  forward(proxyLeft, proxyRight, log)
  forward(proxyRight, proxyLeft, log)
  return {
    a: Peer.fromDuplex(client, { streamWindow: 64 }),
    b: Peer.fromDuplex(server),
    log,
    close: () => client.close(),
  }
}

const Device = contract({
  requests: {
    screenshot: request<{ scale: number }, ArrayBuffer>(),
    reset: request<void, void>(),
    watch: request<{ on: (v: unknown) => void }, { ok: boolean }>(),
  },
  streams: {
    video: stream({
      params: type<{ fps: number }>(),
      methods: { setBitrate: method<{ kbps: number }, number>() },
      events: {
        config: event<{ width: number; at: Date }>({ sticky: true }),
        frame: event<ArrayBuffer>({ binary: true, lossy: true }),
        log: event<string>(),
      },
    }),
  },
})

describe("through a forwarding relay", () => {
  it("carries requests, null results, binary results and callbacks", async () => {
    const { a, b, log } = viaProxy()
    let remote: ((v: unknown) => Promise<void>) | undefined
    b.expose(Device, {
      screenshot: ({ scale }) => new Uint8Array([scale, 2, 3]).buffer,
      reset: () => {},
      watch: ({ on }) => {
        remote = on as (v: unknown) => Promise<void>
        return { ok: true }
      },
      video: () => ({ setBitrate: ({ kbps }) => kbps }),
    })
    const device = a.client(Device)
    expect(toArray(await device.screenshot({ scale: 9 }))).toEqual([9, 2, 3])
    expect(await device.reset()).toBeNull()
    const seen: unknown[] = []
    expect(await device.watch({ on: (v) => seen.push(v) })).toEqual({
      ok: true,
    })
    await remote?.({ at: new Date(7) })
    await flush()
    expect(seen).toEqual([{ at: new Date(7) }])
    expect(log.some((m) => m.includes('"jsonrpc"'))).toBe(false)
    expect(log.some((m) => m.includes('"result":null'))).toBe(true)
  })

  it("carries streams: open, methods, sticky, binary and text events, credits, close", async () => {
    const { a, b, log } = viaProxy()
    let emit: ((event: "log", v: string) => Promise<boolean>) | undefined
    let frame: ((v: ArrayBuffer) => Promise<boolean>) | undefined
    let disposed = 0
    b.expose(Device, {
      screenshot: () => bytes(),
      reset: () => {},
      watch: () => ({ ok: true }),
      video: ({ fps }, s) => {
        s.emit("config", { width: fps * 10, at: new Date(1) })
        emit = (e, v) => s.emit(e, v)
        frame = (v) => s.emit("frame", v)
        return { setBitrate: ({ kbps }) => kbps * 2, dispose: () => disposed++ }
      },
    })
    const video = await a.client(Device).video({ fps: 6 })
    const configs: unknown[] = []
    const frames: number[][] = []
    const logs: string[] = []
    video.onConfig.subscribe((v) => configs.push(v))
    video.onFrame.subscribe((v) => frames.push(toArray(v)))
    video.onLog.subscribe((v) => logs.push(v))
    await flush()
    expect(configs).toEqual([{ width: 60, at: new Date(1) }])
    expect(await video.setBitrate({ kbps: 500 })).toBe(1000)
    expect(await frame?.(bytes(1, 2))).toBe(true)
    for (let i = 0; i < 20; i++) {
      expect(await emit?.("log", `line ${i}`)).toBe(true)
    }
    await flush(60)
    expect(frames).toEqual([[1, 2]])
    expect(logs).toHaveLength(20)
    expect(log.some((m) => m.includes('"$stream.ack"'))).toBe(true)
    video.close(4000, "bye")
    expect(await video.closed).toEqual({ code: 4000, reason: "bye" })
    expect(disposed).toBe(1)
  })

  it("closes every stream on both sides when a side disconnects", async () => {
    const { a, b, close } = viaProxy()
    let disposed = 0
    b.handleStream("s", () => ({ dispose: () => disposed++ }))
    const s = await a.openStream("s")
    close()
    expect((await s.closed).code).toBe(1006)
    // This relay does not propagate the close; a relay may also close the other side
    expect(disposed).toBe(0)
    b.dispose()
    expect(disposed).toBe(1)
  })
})
