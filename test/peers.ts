import { EventDispatcher } from "@tioniq/eventiq"
import type { ChannelCloseEvent, DuplexChannel, PeerOptions } from "../src"
import { Peer } from "../src"

type Message = string | ArrayBufferLike

/**
 * One end of an in-memory ordered duplex channel. Messages reach the other end in a microtask, in
 * the order they were sent; `hold()` keeps them until `release()`
 */
export class MemoryChannel implements DuplexChannel {
  readonly onMessage = new EventDispatcher<Message>()
  readonly onClose = new EventDispatcher<ChannelCloseEvent | undefined>()
  readonly onOpen = new EventDispatcher()
  readonly sent: Message[] = []
  isOpen = true
  bufferedAmount = 0
  other!: MemoryChannel
  private _held: Message[] | undefined

  send(message: Message): void {
    if (!this.isOpen) {
      throw new Error("Channel is closed")
    }
    this.sent.push(message)
    if (this._held !== undefined) {
      this._held.push(message)
      return
    }
    const other = this.other
    Promise.resolve().then(() => other.receive(message))
  }

  receive(message: Message): void {
    if (this.isOpen) {
      this.onMessage.dispatch(message)
    }
  }

  hold(): void {
    this._held ??= []
  }

  release(): void {
    const held = this._held ?? []
    this._held = undefined
    for (const message of held) {
      this.other.receive(message)
    }
  }

  close(code?: number, reason?: string): void {
    if (!this.isOpen) {
      return
    }
    this.isOpen = false
    this.other.isOpen = false
    const event = { code: code ?? 1000, reason }
    Promise.resolve().then(() => {
      this.onClose.dispatch(event)
      this.other.onClose.dispatch(event)
    })
  }

  sentText(): unknown[] {
    return this.sent
      .filter((m): m is string => typeof m === "string")
      .map((m) => JSON.parse(m))
  }
}

export function memoryPair(): [MemoryChannel, MemoryChannel] {
  const a = new MemoryChannel()
  const b = new MemoryChannel()
  a.other = b
  b.other = a
  return [a, b]
}

export function peerPair(options?: PeerOptions, optionsB?: PeerOptions) {
  const [channelA, channelB] = memoryPair()
  const a = Peer.fromDuplex(channelA, options)
  const b = Peer.fromDuplex(channelB, optionsB ?? options)
  return { a, b, channelA, channelB }
}
