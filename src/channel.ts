import { EventDispatcher, type EventObserver } from "@tioniq/eventiq"
import type { Channel } from "@tioniq/json-rpc"
import { isBinary, toBytes } from "./binary.ts"
import type { PromiseOrValue } from "./utils.ts"

export interface ChannelCloseEvent {
  readonly code?: number
  readonly reason?: string
}

/**
 * Bytes waiting in the transport's send buffer. Lossy stream events are dropped while it is over
 * the peer's `lossyThreshold`
 */
export interface Buffered {
  readonly bufferedAmount?: number
}

export type TextChannel = Channel<string> & Buffered

export type BinaryChannel = Channel<ArrayBufferLike> & Buffered

/**
 * One ordered channel carrying text and binary messages, such as a WebSocket or an RTCDataChannel.
 * Text and binary messages keep their relative order
 */
export interface DuplexChannel extends Buffered {
  readonly onMessage: EventObserver<string | ArrayBufferLike>
  readonly onClose?: EventObserver<ChannelCloseEvent | undefined>
  readonly onOpen?: EventObserver
  readonly isOpen?: boolean

  send(message: string | ArrayBufferLike): PromiseOrValue<void>

  close?(code?: number, reason?: string): PromiseOrValue<void>
}

/**
 * Splits one duplex channel into the text and binary channels a peer takes
 */
export function splitDuplexChannel(
  channel: DuplexChannel,
): [TextChannel, BinaryChannel] {
  const text: TextChannel = {
    onMessage: channel.onMessage
      .where((m) => typeof m === "string")
      .map((m) => m as string),
    send: (message) => channel.send(message),
    get onClose() {
      return channel.onClose as EventObserver | undefined
    },
    get onOpen() {
      return channel.onOpen
    },
    get isOpen() {
      return channel.isOpen
    },
    close: channel.close
      ? (code?: number, reason?: string) => channel.close?.(code, reason)
      : undefined,
    get bufferedAmount() {
      return channel.bufferedAmount
    },
  } as TextChannel
  const binary: BinaryChannel = {
    onMessage: channel.onMessage
      .where((m) => typeof m !== "string")
      .map((m) => m as ArrayBufferLike),
    send: (message) => channel.send(message),
    get isOpen() {
      return channel.isOpen
    },
    get bufferedAmount() {
      return channel.bufferedAmount
    },
  } as BinaryChannel
  return [text, binary]
}

/**
 * The parts of a browser `WebSocket`, or of a `ws` WebSocket in Node.js, that jrx uses
 */
export interface WebSocketLike {
  binaryType: string
  readonly readyState: number
  readonly bufferedAmount?: number

  send(data: string | ArrayBufferLike): void

  close(code?: number, reason?: string): void

  addEventListener(
    type: "message" | "close" | "open" | "error",
    // biome-ignore lint/suspicious/noExplicitAny: browser and Node.js event types differ
    listener: (event: any) => void,
  ): void
}

/**
 * The parts of an `RTCDataChannel` that jrx uses
 */
export interface DataChannelLike {
  binaryType: string
  readonly readyState: string
  readonly bufferedAmount?: number

  send(data: string | ArrayBuffer): void

  close(): void

  addEventListener(
    type: "message" | "close" | "open" | "error",
    // biome-ignore lint/suspicious/noExplicitAny: browser and Node.js event types differ
    listener: (event: any) => void,
  ): void
}

/**
 * Adapts a WebSocket to a duplex channel. Sets `binaryType` to `arraybuffer`
 */
export function webSocketChannel(socket: WebSocketLike): DuplexChannel {
  return eventTargetChannel(socket, {
    isOpen: () => socket.readyState === 1,
    send: (message) => socket.send(message),
    close: (code, reason) => socket.close(code, reason),
    closeEvent: (event) => ({ code: event?.code, reason: event?.reason }),
  })
}

/**
 * Adapts an ordered RTCDataChannel to a duplex channel. Sets `binaryType` to `arraybuffer`
 */
export function dataChannelChannel(channel: DataChannelLike): DuplexChannel {
  return eventTargetChannel(channel, {
    isOpen: () => channel.readyState === "open",
    send: (message) => channel.send(message as string | ArrayBuffer),
    close: () => channel.close(),
    closeEvent: () => ({}),
  })
}

function eventTargetChannel(
  target: WebSocketLike | DataChannelLike,
  options: {
    isOpen(): boolean
    send(message: string | ArrayBufferLike): void
    close(code?: number, reason?: string): void
    // biome-ignore lint/suspicious/noExplicitAny: browser and Node.js event types differ
    closeEvent(event: any): ChannelCloseEvent
  },
): DuplexChannel {
  target.binaryType = "arraybuffer"
  const onMessage = new EventDispatcher<string | ArrayBufferLike>()
  const onClose = new EventDispatcher<ChannelCloseEvent | undefined>()
  const onOpen = new EventDispatcher()
  let closed = false
  target.addEventListener("message", (event: { data: unknown }) => {
    const data = event.data
    if (typeof data === "string") {
      onMessage.dispatch(data)
      return
    }
    if (isBinary(data)) {
      onMessage.dispatch(
        data instanceof ArrayBuffer ? data : toBytes(data).slice().buffer,
      )
      return
    }
    if (typeof Blob !== "undefined" && data instanceof Blob) {
      data.arrayBuffer().then((buffer) => onMessage.dispatch(buffer))
    }
  })
  target.addEventListener("close", (event: unknown) => {
    if (closed) {
      return
    }
    closed = true
    onClose.dispatch(options.closeEvent(event))
  })
  target.addEventListener("open", () => onOpen.dispatch())
  // A ws socket in Node.js throws an "error" event nobody listens to; the "close" event that
  // follows reports the failure
  target.addEventListener("error", () => {})
  return {
    onMessage,
    onClose,
    onOpen,
    get isOpen() {
      return options.isOpen()
    },
    get bufferedAmount() {
      return target.bufferedAmount
    },
    send: options.send,
    close: options.close,
  }
}
