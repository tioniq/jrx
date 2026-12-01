import { RpcException } from "@tioniq/json-rpc"
import {
  stream,
  type Call,
  type Middleware,
  contract,
  event,
  method,
  notification,
  request,
} from "../src"
import { flush } from "./helpers"
import { peerPair } from "./peers"

const Api = contract({
  requests: {
    tap: request<{ x: number }, string>(),
    secret: request<void, string>(),
  },
  notifications: { touch: notification<{ x: number }>() },
  streams: {
    video: stream({
      methods: { start: method<void, string>() },
      events: { data: event<string>() },
    }),
  },
})

function setup() {
  const pair = peerPair()
  const touches: unknown[] = []
  pair.b.expose(Api, {
    tap: ({ x }) => `tap ${x}`,
    secret: () => "secret",
    touch: (p) => {
      touches.push(p)
    },
    video: () => ({ start: () => "started" }),
  })
  return { ...pair, touches }
}

function describeCall(call: Call): string {
  return call.stream
    ? `${call.direction} ${call.kind} ${call.stream.name}#${call.stream.id}.${call.method}`
    : `${call.direction} ${call.kind} ${call.method}`
}

describe("incoming middleware", () => {
  it("runs around every request, notification, stream open and stream method", async () => {
    const { a, b } = setup()
    const seen: string[] = []
    b.use(async (call, next) => {
      seen.push(describeCall(call))
      return next()
    })
    const client = a.client(Api)
    await client.tap({ x: 1 })
    await client.touch({ x: 2 })
    const video = await client.video()
    await video.start()
    await flush()
    expect(seen).toEqual([
      "incoming request tap",
      "incoming notification touch",
      "incoming stream.open video#1.video",
      "incoming stream.method video#1.start",
    ])
  })

  it("runs in the order added, like an onion", async () => {
    const { a, b } = setup()
    const order: string[] = []
    const layer =
      (name: string): Middleware =>
      async (_call, next) => {
        order.push(`${name} in`)
        const result = await next()
        order.push(`${name} out`)
        return result
      }
    b.use(layer("outer"))
    b.use(layer("inner"))
    await a.client(Api).tap({ x: 1 })
    expect(order).toEqual(["outer in", "inner in", "inner out", "outer out"])
  })

  it("tracks activity", async () => {
    const { a, b } = setup()
    const actions: string[] = []
    b.use((call, next) => {
      if (call.kind !== "stream.method") {
        actions.push(call.method)
      }
      return next()
    })
    const client = a.client(Api)
    await client.tap({ x: 1 })
    await client.touch({ x: 1 })
    await flush()
    expect(actions).toEqual(["tap", "touch"])
  })

  it("short-circuits: refuses a call without running the handler", async () => {
    const { a, b, touches } = setup()
    b.use((call, next) => {
      if (call.method === "secret") {
        throw new RpcException({ code: 401, message: "Unauthorized" })
      }
      if (call.kind === "notification") {
        return undefined
      }
      if (call.kind === "stream.open") {
        throw new RpcException({ code: 403, message: "No streams" })
      }
      return next()
    })
    const client = a.client(Api)
    await expect(client.secret()).rejects.toMatchObject({
      code: 401,
      message: "Unauthorized",
    })
    expect(await client.tap({ x: 1 })).toBe("tap 1")
    await client.touch({ x: 1 })
    await flush()
    expect(touches).toEqual([])
    await expect(client.video()).rejects.toMatchObject({ code: 403 })
  })

  it("answers a call itself and replaces params", async () => {
    const { a, b } = setup()
    b.use((call, next) => {
      if (call.method === "secret") {
        return "cached"
      }
      if (call.method === "tap") {
        call.params = { x: (call.params as { x: number }).x * 10 }
      }
      return next()
    })
    const client = a.client(Api)
    expect(await client.secret()).toBe("cached")
    expect(await client.tap({ x: 2 })).toBe("tap 20")
  })

  it("maps errors", async () => {
    const { a, b } = peerPair()
    b.handle("fail", () => {
      throw new Error("database password is hunter2")
    })
    b.use(async (_call, next) => {
      try {
        return await next()
      } catch {
        throw new RpcException({ code: 500, message: "Internal" })
      }
    })
    await expect(a.request("fail")).rejects.toMatchObject({
      code: 500,
      message: "Internal",
    })
  })

  it("logs every call with its duration and outcome", async () => {
    const { a, b } = peerPair()
    b.handle("ok", () => 1)
    b.handle("bad", () => Promise.reject(new Error("x")))
    const log: string[] = []
    b.use(async (call, next) => {
      const started = Date.now()
      try {
        const result = await next()
        log.push(`${call.method} ok ${Date.now() - started >= 0}`)
        return result
      } catch (e) {
        log.push(`${call.method} failed ${(e as Error).message}`)
        throw e
      }
    })
    await a.request("ok")
    await a.request("bad").catch(() => {})
    expect(log).toEqual(["ok ok true", "bad failed x"])
  })

  it("gives incoming calls the peer and a signal", async () => {
    const { a, b } = setup()
    const calls: Call[] = []
    b.use((call, next) => {
      calls.push(call)
      return next()
    })
    await a.client(Api).tap({ x: 1 })
    expect(calls[0].peer).toBe(b)
    expect(calls[0].signal?.aborted).toBe(false)
  })

  it("stops when disposed", async () => {
    const { a, b } = setup()
    let count = 0
    const registration = b.use((_call, next) => {
      count++
      return next()
    })
    await a.client(Api).tap({ x: 1 })
    registration.dispose()
    registration.dispose()
    await a.client(Api).tap({ x: 1 })
    expect(count).toBe(1)
  })

  it("rejects a second call of next", async () => {
    const { a, b } = setup()
    b.use(async (_call, next) => {
      await next()
      return next()
    })
    await expect(a.client(Api).tap({ x: 1 })).rejects.toMatchObject({
      message: "next() called more than once",
    })
  })

  it("logs a failing notification middleware", async () => {
    const errors: unknown[][] = []
    const logger = {
      error: (...a: unknown[]) => errors.push(a),
      warn() {},
      info() {},
      debug() {},
    }
    const { a, b } = peerPair(undefined, { logger })
    b.onNotification("n", () => {})
    b.use(() => {
      throw new Error("boom")
    })
    await a.notify("n", {})
    await flush()
    expect(errors.some((e) => String(e[0]).includes("Notification"))).toBe(true)
  })
})

describe("outgoing middleware", () => {
  it("runs around every outgoing request, notification, stream open and stream method", async () => {
    const { a } = setup()
    const seen: string[] = []
    a.useOutgoing((call, next) => {
      seen.push(describeCall(call))
      return next()
    })
    const client = a.client(Api)
    await client.tap({ x: 1 })
    await client.touch({ x: 1 })
    const video = await client.video()
    await video.start()
    expect(seen).toEqual([
      "outgoing request tap",
      "outgoing notification touch",
      "outgoing stream.open video#1.video",
      "outgoing stream.method video#1.start",
    ])
  })

  it("sees results and errors of outgoing calls", async () => {
    const { a } = setup()
    const breadcrumbs: string[] = []
    a.useOutgoing(async (call, next) => {
      try {
        const result = await next()
        breadcrumbs.push(`${call.method} -> ${JSON.stringify(result)}`)
        return result
      } catch (e) {
        breadcrumbs.push(
          `${call.method} failed ${(e as { code: number }).code}`,
        )
        throw e
      }
    })
    await a.request("tap", { x: 4 })
    await a.request("missing").catch(() => {})
    expect(breadcrumbs).toEqual(['tap -> "tap 4"', "missing failed -32601"])
  })

  it("can answer without sending and carries the caller's signal", async () => {
    const { a, channelA } = setup()
    const controller = new AbortController()
    let signal: AbortSignal | undefined
    a.useOutgoing((call, next) => {
      signal = call.signal
      return call.method === "local" ? "from cache" : next()
    })
    expect(await a.request("local", {}, { signal: controller.signal })).toBe(
      "from cache",
    )
    expect(signal).toBe(controller.signal)
    await flush()
    expect(channelA.sent).toEqual([])
  })
})
