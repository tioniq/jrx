/**
 * A call on a stream that is closed, or that closed while the call was in flight
 */
export class StreamClosedError extends Error {
  readonly code: number
  readonly reason?: string

  constructor(code: number, reason?: string) {
    super(reason ? `Stream closed: ${reason}` : "Stream closed")
    this.name = "StreamClosedError"
    this.code = code
    this.reason = reason
  }
}
