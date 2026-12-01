/**
 * Method names jrx adds on top of plain JSON-RPC. A peer or relay that does not know them forwards
 * or rejects them like any other method
 */
export const Methods: Readonly<{
  streamOpen: "$stream.open"
  streamMethod: "$stream.method"
  streamSubscribe: "$stream.subscribe"
  streamUnsubscribe: "$stream.unsubscribe"
  streamAck: "$stream.ack"
  streamClose: "$stream.close"
  streamEvent: "$stream.event"
  streamClosed: "$stream.closed"
  binary: "$binary"
}> = Object.freeze({
  /** Request, opener to acceptor: `{id, name, params, window?}`, answered with `{}` */
  streamOpen: "$stream.open",
  /** Request, opener to acceptor: `{id, method, params}`, answered with `{result}` */
  streamMethod: "$stream.method",
  /** Notification, opener to acceptor: `{id, event}` */
  streamSubscribe: "$stream.subscribe",
  /** Notification, opener to acceptor: `{id, event}` */
  streamUnsubscribe: "$stream.unsubscribe",
  /** Notification, opener to acceptor: `{id, bytes}` */
  streamAck: "$stream.ack",
  /** Request, opener to acceptor: `{id, code?, reason?}`, answered with `{}` */
  streamClose: "$stream.close",
  /**
   * Notification, acceptor to opener: `{id, event, data, size?}`. As a binary frame the payload
   * starts with the header written by `encodeStreamEventHeader`
   */
  streamEvent: "$stream.event",
  /** Notification, acceptor to opener: `{id, code, reason?}` */
  streamClosed: "$stream.closed",
  /** Binary frame carrying the bytes of a `binary` typed value: `[u32 reference][data]` */
  binary: "$binary",
})

/**
 * Prefix of the notification a callback (a `function` typed value) is called with
 */
export const callbackMethodPrefix = "func." as const

/**
 * Close codes of a stream, after the WebSocket ones
 */
export const CloseCodes: Readonly<{
  normal: 1000
  abnormal: 1006
  error: 1011
}> = Object.freeze({
  /** Closed on purpose by either side */
  normal: 1000,
  /** The connection under the stream closed */
  abnormal: 1006,
  /** The stream failed */
  error: 1011,
})

/**
 * JSON-RPC error codes jrx answers with, in the server-defined range
 */
export const ErrorCodes: Readonly<{ streamClosed: -32010 }> = Object.freeze({
  /** The stream id is unknown or the stream is already closed */
  streamClosed: -32010,
})
