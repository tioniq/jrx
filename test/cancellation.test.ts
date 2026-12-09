import { RequestTimeoutException } from "@tioniq/json-rpc"
import { stream, contract, method, request, type } from "../src"
import { flush, recordingLogger } from "./helpers"
import { type MemoryChannel, peerPair } from "./peers"

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

/** Every jrx protocol message a channel sent, by method */
function protocol(channel: MemoryChannel, name: string): unknown[] {
  return channel
    .sentText()
    .filter((m) => (m as { method?: string }).method === name)
    .map((m) => (m as { params: unknown }).params)
}

const Slow = stream({
  params: type<void>(),
  methods: {
    wait: method<void, string>(),
  },
  events: {},
})

describe("timeouts", () => {
  it("rejects a request that is not answered in time", async () => {
    const { a, b } = peerPair()
    b.handle("never", () => new Promise(() => {}))
    const error = await a
      .request("never", {}, { timeout: 10 })
      .catch((e: unknown) => e)
    expect(error).toBeInstanceOf(RequestTimeoutException)
    expect((error as RequestTimeoutException).timeout).toBe(10)
  })

  it("resolves a request answered in time", async () => {
    const { a, b } = peerPair()
    b.handle("echo", (p) => p)
    expect(await a.request("echo", "hi", { timeout: 1000 })).toBe("hi")
  })

  it("applies the peer's requestTimeout to contract clients", async () => {
    const Api = contract({ requests: { never: request<void, string>() } })
    const { a, b } = peerPair({ requestTimeout: 10 }, {})
    b.handle("never", () => new Promise(() => {}))
    await expect(a.client(Api).never()).rejects.toBeInstanceOf(
      RequestTimeoutException,
    )
  })

  it("lets a call override the peer's requestTimeout", async () => {
    const { a, b } = peerPair({ requestTimeout: 10 }, {})
    b.handle("late", async () => {
      await sleep(30)
      return "late"
    })
    expect(
      await a.request("late", {}, { timeout: Number.POSITIVE_INFINITY }),
    ).toBe("late")
  })

  it("rejects a stream method call that is not answered in time", async () => {
    const { a, b } = peerPair()
    b.handleStream(
      "slow",
      () => ({ wait: () => new Promise<string>(() => {}) }),
      Slow,
    )
    const handle = await a.client(contract({ streams: { slow: Slow } })).slow()
    await expect(
      handle.wait(undefined, { timeout: 10 }),
    ).rejects.toBeInstanceOf(RequestTimeoutException)
    expect(handle.alive).toBe(true)
  })

  it("limits only the opening of a stream", async () => {
    const { a, b } = peerPair()
    b.handleStream("slow", () => ({ wait: () => "done" }), Slow)
    const handle = await a
      .client(contract({ streams: { slow: Slow } }))
      .slow(undefined, { timeout: 10 })
    await sleep(30)
    expect(handle.alive).toBe(true)
    expect(await handle.wait()).toBe("done")
  })

  it("rejects a stream that does not open in time and closes it on the other side", async () => {
    const { a, b, channelA } = peerPair()
    let release: (() => void) | undefined
    let disposed = 0
    b.handleStream("slow", async () => {
      await new Promise<void>((r) => {
        release = r
      })
      return { dispose: () => disposed++ }
    })
    await expect(
      a.openStream("slow", {}, { timeout: 10 }),
    ).rejects.toBeInstanceOf(RequestTimeoutException)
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
})

describe("abort", () => {
  it("still rejects with the signal's reason and ignores the late answer quietly", async () => {
    const { logger, errors } = recordingLogger()
    const { a, b } = peerPair({ logger }, {})
    let finish: ((value: string) => void) | undefined
    b.handle(
      "slow",
      () =>
        new Promise<string>((r) => {
          finish = r
        }),
    )
    const controller = new AbortController()
    const result = a.request("slow", {}, { signal: controller.signal })
    await flush()
    controller.abort(new Error("stop"))
    await expect(result).rejects.toThrow("stop")
    finish?.("late")
    await flush()
    expect(errors).toEqual([])
  })
})

describe("cancellation", () => {
  it("aborts the other side's handler signal when a request is aborted", async () => {
    const { a, b } = peerPair({ cancellation: true })
    let signal: AbortSignal | undefined
    b.handle("slow", (_p, context) => {
      signal = context.signal
      return new Promise(() => {})
    })
    const controller = new AbortController()
    const result = a.request("slow", {}, { signal: controller.signal })
    await flush()
    expect(signal?.aborted).toBe(false)
    controller.abort("user left")
    await expect(result).rejects.toBe("user left")
    await flush()
    expect(signal?.aborted).toBe(true)
  })

  it("aborts the other side's handler signal when a request times out", async () => {
    const { a, b } = peerPair({ cancellation: true })
    let signal: AbortSignal | undefined
    b.handle("slow", (_p, context) => {
      signal = context.signal
      return new Promise(() => {})
    })
    await expect(a.request("slow", {}, { timeout: 10 })).rejects.toBeInstanceOf(
      RequestTimeoutException,
    )
    await flush()
    expect(signal?.aborted).toBe(true)
  })

  it("gives middleware the request's signal", async () => {
    const { a, b } = peerPair({ cancellation: true })
    const signals: AbortSignal[] = []
    b.use((call, next) => {
      signals.push(call.signal as AbortSignal)
      return next()
    })
    b.handle("slow", () => new Promise(() => {}))
    const controller = new AbortController()
    const result = a.request("slow", {}, { signal: controller.signal })
    await flush()
    controller.abort()
    await result.catch(() => {})
    await flush()
    expect(signals).toHaveLength(1)
    expect(signals[0].aborted).toBe(true)
  })

  it("does not abort the handler's signal without the option on both sides", async () => {
    const { a, b } = peerPair({ cancellation: true }, {})
    let signal: AbortSignal | undefined
    b.handle("slow", (_p, context) => {
      signal = context.signal
      return new Promise(() => {})
    })
    const controller = new AbortController()
    const result = a.request("slow", {}, { signal: controller.signal })
    await flush()
    controller.abort()
    await result.catch(() => {})
    await flush()
    expect(signal?.aborted).toBe(false)
  })
})
