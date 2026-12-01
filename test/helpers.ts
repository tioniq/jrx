/**
 * Lets queued microtasks and the deliveries they cause run
 */
export async function flush(rounds = 20): Promise<void> {
  for (let i = 0; i < rounds; i++) {
    await Promise.resolve()
  }
}

export function bytes(...values: number[]): ArrayBuffer {
  return new Uint8Array(values).buffer
}

export function toArray(buffer: ArrayBufferLike): number[] {
  return Array.from(new Uint8Array(buffer))
}

export function hex(buffer: ArrayBufferLike): string {
  return Array.from(new Uint8Array(buffer))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("")
}

export function fromHex(text: string): ArrayBuffer {
  const out = new Uint8Array(text.length / 2)
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(text.slice(i * 2, i * 2 + 2), 16)
  }
  return out.buffer
}

export const silentLogger = {
  error: () => {},
  warn: () => {},
  info: () => {},
  debug: () => {},
}

export function recordingLogger() {
  const errors: unknown[][] = []
  return {
    errors,
    logger: {
      error: (...args: unknown[]) => errors.push(args),
      warn: () => {},
      info: () => {},
      debug: () => {},
    },
  }
}
