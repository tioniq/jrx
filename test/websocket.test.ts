import type { AddressInfo } from "node:net"
import { WebSocketServer } from "ws"
import { stream, Peer, contract, event, request } from "../src"
import { toArray } from "./helpers"

const Api = contract({
  requests: { screenshot: request<{ scale: number }, ArrayBuffer>() },
  streams: {
    logcat: stream({
      events: {
        line: event<string>({ sticky: true }),
        raw: event<ArrayBuffer>({ binary: true }),
      },
    }),
  },
})

describe("over a real WebSocket", () => {
  let server: WebSocketServer

  afterEach(() => {
    server?.close()
  })

  it("connects a ws server peer and a browser-style WebSocket client peer", async () => {
    server = new WebSocketServer({ port: 0 })
    await new Promise<void>((resolve) =>
      server.once("listening", () => resolve()),
    )
    const serverPeer = new Promise<Peer>((resolve) => {
      server.once("connection", (socket) => {
        const peer = Peer.fromWebSocket(socket)
        peer.expose(Api, {
          screenshot: ({ scale }) => new Uint8Array([scale, 0x0a, 255]).buffer,
          logcat: (_p, s) => {
            s.emit("line", "first")
            setTimeout(() => s.emit("raw", new Uint8Array([1, 2])), 5)
            return {}
          },
        })
        resolve(peer)
      })
    })
    const port = (server.address() as AddressInfo).port
    const socket = new WebSocket(`ws://127.0.0.1:${port}`)
    const client = Peer.fromWebSocket(socket)
    expect(client.state.value).toBe("connecting")
    await new Promise<void>((resolve) =>
      client.state.subscribe((s) => s === "open" && resolve()),
    )
    const runner = await serverPeer

    const api = client.client(Api)
    expect(toArray(await api.screenshot({ scale: 3 }))).toEqual([3, 0x0a, 255])
    const logcat = await api.logcat()
    const lines: string[] = []
    const raw = new Promise<number[]>((resolve) =>
      logcat.onRaw.subscribe((v) => resolve(toArray(v))),
    )
    logcat.onLine.subscribe((v) => lines.push(v))
    expect(await raw).toEqual([1, 2])
    expect(lines).toEqual(["first"])

    const closed = new Promise((resolve) => runner.onClose.subscribe(resolve))
    client.close(4000, "bye")
    expect(await closed).toEqual({ code: 4000, reason: "bye" })
    expect(await logcat.closed).toEqual({
      code: 1006,
      reason: "connection closed",
    })
  })
})
