import type { EventObserver, Variable } from "@tioniq/eventiq"
import {
  stream,
  type Client,
  type Implementation,
  type StreamHandle,
  type StreamState,
  contract,
  event,
  method,
  notification,
  request,
  type,
} from "../src"
import { peerPair } from "./peers"

const Video = stream({
  params: type<{ fps: number }>(),
  methods: { start: method<{ at: number }, string>(), stop: method() },
  events: {
    data: event<ArrayBuffer>({ binary: true }),
    init: event<{ width: number }>({ sticky: true }),
  },
})

const Api = contract({
  requests: {
    add: request<{ a: number; b: number }, number>(),
    reset: request(),
  },
  notifications: { touch: notification<{ x: number }>() },
  streams: { video: Video },
})

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B
  ? 1
  : 2
  ? true
  : false

function assertType<T extends true>(_value?: T) {}

/**
 * Compile-time checks: `tsc --noEmit`, run before the tests, fails on any error here, including an
 * unused @ts-expect-error
 */
describe("public types", () => {
  it("type the contract client", () => {
    const check = (client: Client<typeof Api>) => {
      assertType<Equal<ReturnType<typeof client.add>, Promise<number>>>()
      client.add({ a: 1, b: 2 }, { signal: AbortSignal.timeout(10) })
      client.reset()
      client.touch({ x: 1 })
      // @ts-expect-error wrong params
      client.add({ a: 1 })
      // @ts-expect-error params are required
      client.add()
      // @ts-expect-error not in the contract
      client.missing()
      // @ts-expect-error a notification takes params of its type
      client.touch({ y: 1 })
    }
    expect(typeof check).toBe("function")
  })

  it("type the stream handle", () => {
    const check = (video: StreamHandle<typeof Video>) => {
      assertType<Equal<typeof video.state, Variable<StreamState>>>()
      assertType<Equal<typeof video.onData, EventObserver<ArrayBuffer>>>()
      assertType<Equal<typeof video.onInit, EventObserver<{ width: number }>>>()
      assertType<Equal<ReturnType<typeof video.start>, Promise<string>>>()
      video.stop()
      video.close(1000, "done")
      const alive: boolean = video.alive
      // @ts-expect-error no such event
      video.onMissing
      // @ts-expect-error events are not under `on.`
      video.on
      // @ts-expect-error wrong method params
      video.start({ at: "now" })
      return alive
    }
    expect(typeof check).toBe("function")
  })

  it("enforce the implementation of a contract", () => {
    class Good implements Implementation<typeof Api> {
      add(p: { a: number; b: number }) {
        return p.a + p.b
      }

      reset() {}

      touch() {}

      video(_params: { fps: number }) {
        return { start: async () => "ok", stop: () => {} }
      }
    }

    class MissingStreamMethod implements Implementation<typeof Api> {
      add() {
        return 1
      }

      reset() {}

      touch() {}

      // @ts-expect-error the stream method stop is missing
      video() {
        return { start: () => "ok" }
      }
    }

    class WrongResult implements Implementation<typeof Api> {
      // @ts-expect-error add returns a string
      add() {
        return "1"
      }

      reset() {}

      touch() {}

      video() {
        return { start: () => "ok", stop: () => {} }
      }
    }

    // @ts-expect-error touch is missing
    class MissingNotification implements Implementation<typeof Api> {
      add() {
        return 1
      }

      reset() {}

      video() {
        return { start: () => "ok", stop: () => {} }
      }
    }

    const { b } = peerPair()
    b.expose(Api, new Good())
    expect([
      MissingStreamMethod,
      WrongResult,
      MissingNotification,
    ]).toHaveLength(3)
  })

  it("type emit by event", () => {
    const { b } = peerPair()
    b.handleStream(
      "video",
      (params, s) => {
        assertType<Equal<typeof params, { fps: number }>>()
        s.emit("data", new Uint8Array(1))
        s.emit("data", new ArrayBuffer(1))
        s.emit("init", { width: params.fps })
        // @ts-expect-error wrong value for the event
        s.emit("init", { height: 1 })
        // @ts-expect-error binary events take bytes
        s.emit("data", "text")
        // @ts-expect-error no such event
        s.emit("missing", 1)
        return { start: () => "", stop: () => {} }
      },
      Video,
    )
    expect(true).toBe(true)
  })
})
