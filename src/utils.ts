export type PromiseOrValue<T> = Promise<T> | T

export function isPromise<T>(value: unknown): value is Promise<T> {
  return value instanceof Promise
}

/**
 * Calls `fn` with the value right away when it is not a promise, so a chain of synchronous steps
 * keeps the order in which they were started
 */
export function thenValue<T, R>(
  value: PromiseOrValue<T>,
  fn: (value: T) => PromiseOrValue<R>,
): PromiseOrValue<R> {
  if (isPromise<T>(value)) {
    return value.then(fn)
  }
  return fn(value)
}

export function runSequentially(
  tasks: (() => PromiseOrValue<void>)[],
  from = 0,
): PromiseOrValue<void> {
  for (let i = from; i < tasks.length; i++) {
    const result = tasks[i]()
    if (isPromise(result)) {
      return result.then(() => runSequentially(tasks, i + 1))
    }
  }
}

export function noop(): void {}

export function uuid(): string {
  const cryptoObject = (
    globalThis as { crypto?: { randomUUID?: () => string } }
  ).crypto
  if (typeof cryptoObject?.randomUUID === "function") {
    return cryptoObject.randomUUID()
  }
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0
    const v = c === "x" ? r : (r & 0x3) | 0x8
    return v.toString(16)
  })
}

export function abortReason(signal: AbortSignal): unknown {
  if (signal.reason !== undefined) {
    return signal.reason
  }
  const error = new Error("The operation was aborted")
  error.name = "AbortError"
  return error
}

/**
 * Settles with `promise`, or rejects with the signal's reason as soon as the signal aborts
 */
export function raceAbort<T>(
  promise: Promise<T>,
  signal: AbortSignal | undefined,
  onAbort?: () => void,
): Promise<T> {
  if (!signal) {
    return promise
  }
  if (signal.aborted) {
    onAbort?.()
    return Promise.reject(abortReason(signal))
  }
  return new Promise<T>((resolve, reject) => {
    const listener = () => {
      onAbort?.()
      reject(abortReason(signal))
    }
    signal.addEventListener("abort", listener, { once: true })
    promise.then(
      (value) => {
        signal.removeEventListener("abort", listener)
        resolve(value)
      },
      (error) => {
        signal.removeEventListener("abort", listener)
        reject(error)
      },
    )
  })
}
