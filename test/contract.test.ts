import {
  stream,
  contract,
  event,
  method,
  notification,
  request,
  type,
} from "../src/contract"

describe("contract values", () => {
  it("keeps the names at runtime", () => {
    const Api = contract({
      requests: { button: request<{ name: string }, void>() },
      notifications: { touch: notification<{ x: number }>() },
      streams: {
        video: stream({
          params: type<{ fps: number }>(),
          methods: { start: method() },
          events: { data: event<ArrayBuffer>({ binary: true, lossy: true }) },
        }),
      },
    })
    expect(Object.keys(Api.requests)).toEqual(["button"])
    expect(Object.keys(Api.notifications)).toEqual(["touch"])
    expect(Object.keys(Api.streams.video.methods)).toEqual(["start"])
    expect(Api.streams.video.events.data.options).toEqual({
      sticky: false,
      binary: true,
      lossy: true,
    })
    expect(Object.isFrozen(Api)).toBe(true)
  })

  it("defaults event options to false", () => {
    expect(event().options).toEqual({
      sticky: false,
      binary: false,
      lossy: false,
    })
  })

  it.each([
    "state",
    "alive",
    "onClose",
    "closed",
    "close",
    "dispose",
    "then",
    "subscribed",
    "unsubscribed",
    "onData",
    "on1",
    "_private",
    "has space",
  ])("rejects the stream method name %s", (name) => {
    expect(() => stream({ methods: { [name]: method() } as never })).toThrow(
      TypeError,
    )
  })

  it.each(["once", "on", "online", "start", "getFrame"])(
    "accepts the stream method name %s",
    (name) => {
      expect(() => stream({ methods: { [name]: method() } })).not.toThrow()
    },
  )

  it.each(["close", "Data", "on-data", "on_data", "1st", ""])(
    "rejects the event name %s",
    (name) => {
      expect(() => stream({ events: { [name]: event() } as never })).toThrow(
        TypeError,
      )
    },
  )

  it.each(["then", "$stream.open", "rpc.discover", "func", "func.x", "a\nb"])(
    "rejects the contract member name %s",
    (name) => {
      expect(() =>
        contract({ requests: { [name]: request() } as never }),
      ).toThrow(TypeError)
    },
  )

  it("rejects a name declared in two groups", () => {
    expect(() =>
      contract({
        requests: { ping: request() },
        notifications: { ping: notification() },
      }),
    ).toThrow(/declared twice/)
  })

  it("rejects a member declared with the wrong builder", () => {
    expect(() =>
      contract({ requests: { ping: notification() } as never }),
    ).toThrow(/request\(\)/)
    expect(() => stream({ methods: { go: event() } as never })).toThrow(
      /method\(\)/,
    )
  })
})

describe("contract types", () => {
  it("rejects reserved names at compile time", () => {
    // Each line below must fail to compile; `tsc --noEmit` (run before the tests) fails on an
    // unused @ts-expect-error
    const check = () => {
      // @ts-expect-error a stream method cannot be named like a built-in member
      stream({ methods: { close: method() } })
      // @ts-expect-error nor dispose
      stream({ methods: { dispose: method() } })
      // @ts-expect-error nor then
      stream({ methods: { then: method() } })
      // @ts-expect-error nor like an event handle
      stream({ methods: { onFrame: method() } })
      // @ts-expect-error nor like an implementation hook
      stream({ methods: { subscribed: method() } })
      // @ts-expect-error an event cannot be named close
      stream({ events: { close: event() } })
      // @ts-expect-error event names are camelCase
      stream({ events: { Frame: event() } })
      // @ts-expect-error event names are camelCase
      stream({ events: { frame_data: event() } })
      // @ts-expect-error a contract member cannot start with $
      contract({ requests: { $open: request() } })
      // @ts-expect-error nor be named then
      contract({ streams: { then: stream({}) } })
      // @ts-expect-error nor use the callback prefix
      contract({ notifications: { "func.x": notification() } })
      stream({ methods: { once: method(), start: method() } })
      stream({ events: { data: event(), frameData: event() } })
    }
    expect(typeof check).toBe("function")
  })
})
