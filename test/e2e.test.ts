import { RpcException } from "@tioniq/json-rpc"
import {
  stream,
  type CallContext,
  type Implementation,
  type StreamContext,
  contract,
  event,
  method,
  notification,
  request,
  type,
} from "../src"
import { flush, toArray } from "./helpers"
import { peerPair } from "./peers"

const Video = stream({
  params: type<{ maxSize: number }>(),
  methods: {
    start: method<void, { started: boolean }>(),
    setVideo: method<{ bitRate: number }, number>(),
  },
  events: {
    config: event<{ width: number; height: number }>({ sticky: true }),
    frame: event<ArrayBuffer>({ binary: true, lossy: true }),
  },
})

const Logcat = stream({
  params: type<{ level: "V" | "D" | "I" | "W" | "E" }>(),
  events: { line: event<{ at: Date; text: string }>() },
})

const DeviceApi = contract({
  requests: {
    button: request<{ name: "BACK" | "HOME" }, void>(),
    screenshot: request<void, ArrayBuffer>(),
    stats: request<void, { fps: number; since: Date }>(),
  },
  notifications: {
    touch: notification<{ a: "down" | "up"; x: number; y: number }>(),
  },
  streams: { startVideoStream: Video, logcat: Logcat },
})

class Device implements Implementation<typeof DeviceApi> {
  readonly buttons: string[] = []
  readonly touches: unknown[] = []
  readonly peers: string[] = []
  videoContext: StreamContext<typeof Video> | undefined
  logcatContext: StreamContext<typeof Logcat> | undefined
  disposed: string[] = []

  button(params: { name: "BACK" | "HOME" }, context: CallContext): void {
    this.buttons.push(params.name)
    this.peers.push(context.peer.id)
  }

  screenshot(): ArrayBuffer {
    return new Uint8Array([0x89, 0x50, 0x4e, 0x47]).buffer
  }

  stats() {
    return { fps: 60, since: new Date(1000) }
  }

  touch(params: { a: "down" | "up"; x: number; y: number }): void {
    this.touches.push(params)
  }

  startVideoStream(
    params: { maxSize: number },
    video: StreamContext<typeof Video>,
  ) {
    this.videoContext = video
    video.emit("config", { width: params.maxSize, height: params.maxSize * 2 })
    return {
      start: () => ({ started: true }),
      setVideo: ({ bitRate }: { bitRate: number }) => bitRate,
      dispose: () => {
        this.disposed.push("video")
      },
    }
  }

  logcat(_params: { level: string }, logcat: StreamContext<typeof Logcat>) {
    this.logcatContext = logcat
    return {
      dispose: () => {
        this.disposed.push("logcat")
      },
    }
  }
}

describe("two peers over an in-memory duplex channel", () => {
  it("run a device session end to end", async () => {
    const { a: browser, b: runner, channelA } = peerPair({ streamWindow: 256 })
    const device = new Device()
    runner.expose(DeviceApi, device)
    const activity: string[] = []
    let authorized = false
    runner.use((call, next) => {
      if (!authorized && call.method !== "screenshot") {
        throw new RpcException({ code: 401, message: "Unauthorized" })
      }
      if (call.kind === "request" || call.kind === "notification") {
        activity.push(call.method)
      }
      return next()
    })

    const api = browser.client(DeviceApi)
    await expect(api.button({ name: "BACK" })).rejects.toMatchObject({
      code: 401,
    })
    authorized = true

    expect(await api.button({ name: "HOME" })).toBeNull()
    expect(device.peers).toEqual([runner.id])
    expect(toArray(await api.screenshot())).toEqual([0x89, 0x50, 0x4e, 0x47])
    expect(await api.stats()).toEqual({ fps: 60, since: new Date(1000) })
    await api.touch({ a: "down", x: 1, y: 2 })
    await api.touch({ a: "up", x: 1, y: 2 })

    const video = await api.startVideoStream({ maxSize: 720 })
    const configs: unknown[] = []
    const frames: number[][] = []
    video.onConfig.subscribe((c) => configs.push(c))
    video.onFrame.subscribe((f) => frames.push(toArray(f)))
    expect(await video.start()).toEqual({ started: true })
    expect(await video.setVideo({ bitRate: 8000 })).toBe(8000)
    await device.videoContext?.emit("frame", new Uint8Array([1]))
    await device.videoContext?.emit("frame", new Uint8Array([2]))

    const logcat = await api.logcat({ level: "W" })
    const lines: { at: Date; text: string }[] = []
    logcat.onLine.subscribe((l) => lines.push(l))
    await flush()
    for (let i = 0; i < 50; i++) {
      await device.logcatContext?.emit("line", {
        at: new Date(i),
        text: `line ${i}`,
      })
    }
    await flush(100)

    expect(device.buttons).toEqual(["HOME"])
    expect(device.touches).toEqual([
      { a: "down", x: 1, y: 2 },
      { a: "up", x: 1, y: 2 },
    ])
    expect(configs).toEqual([{ width: 720, height: 1440 }])
    expect(frames).toEqual([[1], [2]])
    expect(lines).toHaveLength(50)
    expect(lines[49]).toEqual({ at: new Date(49), text: "line 49" })
    expect(activity).toEqual([
      "button",
      "screenshot",
      "stats",
      "touch",
      "touch",
    ])

    video.close()
    expect((await video.closed).code).toBe(1000)
    channelA.close()
    expect(await logcat.closed).toEqual({
      code: 1006,
      reason: "connection closed",
    })
    await flush()
    expect(device.disposed.sort()).toEqual(["logcat", "video"])
    expect(browser.state.value).toBe("closed")
    expect(runner.state.value).toBe("closed")
  })

  it("serve the same contract with a class, a contract client, an interface client and calls by name", async () => {
    const { a, b } = peerPair()
    b.expose(DeviceApi, new Device())
    interface DeviceRpc {
      stats(): Promise<{ fps: number; since: Date }>
    }
    const viaContract = await a.client(DeviceApi).stats()
    const viaInterface = await a.client<DeviceRpc>().stats()
    const byName = await a.request("stats")
    expect(viaContract).toEqual(viaInterface)
    expect(byName).toEqual(viaContract)
  })
})
