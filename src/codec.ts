import { type PromiseOrValue, runSequentially, thenValue } from "./utils.ts"

/**
 * Turns values of one type into JSON-safe data and back. A mapped value is written as
 * `{"__jsrType": name, "__jsrData": data}`
 */
export interface TypeMapper<T = unknown> {
  canSerialize(value: unknown): value is T

  /**
   * @param value the value to serialize
   * @param key the property name or array index the value was found under
   */
  serialize(value: T, key?: string): PromiseOrValue<unknown>

  // biome-ignore lint/suspicious/noExplicitAny: the data comes from the other side as parsed JSON
  deserialize(value: any): PromiseOrValue<T>
}

/**
 * The wire form of a mapped value: `{"__jsrType": <type>, "__jsrData": <data>}`
 */
export interface TypedValue {
  __jsrType: string
  __jsrData?: unknown
}

/**
 * Type names a mapper cannot be registered under: they are taken by the message format and by jrx itself
 */
export const reservedTypeNames: readonly string[] = Object.freeze([
  "error",
  "request",
  "response",
  "notification",
  "binary",
  "id",
  "method",
  "func",
])

export function isTypedValue(value: unknown): value is TypedValue {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as TypedValue).__jsrType === "string"
  )
}

/**
 * Applies the type mappers to the values inside a message:
 * - the root value itself is never mapped, and a root array is not walked;
 * - inside objects, arrays are walked but never mapped themselves;
 * - mappers are tried in registration order, then the fallback;
 * - serializers run one after another once the whole value has been walked.
 *
 * {@link encode} does not change the value it is given: objects that hold a mapped value
 * are copied, everything else is shared.
 */
export class Codec {
  private readonly _mappers = new Map<string, TypeMapper>()
  private readonly _fallback: [string, TypeMapper] | undefined
  private readonly _onUnknownType: (type: string) => void

  constructor(options?: {
    fallback?: [string, TypeMapper]
    onUnknownType?: (type: string) => void
  }) {
    this._fallback = options?.fallback
    this._onUnknownType = options?.onUnknownType ?? (() => {})
  }

  setMapper(type: string, mapper: TypeMapper): void {
    this._mappers.set(type, mapper)
  }

  getMapper(type: string): TypeMapper | undefined {
    const mapper = this._mappers.get(type)
    if (mapper !== undefined) {
      return mapper
    }
    if (this._fallback !== undefined && this._fallback[0] === type) {
      return this._fallback[1]
    }
    return undefined
  }

  encode(value: unknown): PromiseOrValue<unknown> {
    if (!isWalkableRoot(value)) {
      return value
    }
    const mappers = Array.from(this._mappers)
    if (this._fallback !== undefined) {
      mappers.push(this._fallback)
    }
    const tasks: (() => PromiseOrValue<void>)[] = []
    const result = encodeObject(
      value as Record<string, unknown>,
      mappers,
      tasks,
    )
    return thenValue(runSequentially(tasks), () => result)
  }

  /**
   * Replaces the mapped values inside `value` in place. `value` must be freshly parsed data
   */
  decode<T>(value: T): PromiseOrValue<T> {
    if (!isWalkableRoot(value)) {
      return value
    }
    const tasks: (() => PromiseOrValue<void>)[] = []
    this._decodeObject(value as Record<string, unknown>, tasks)
    return thenValue(runSequentially(tasks), () => value)
  }

  private _decodeObject(
    object: Record<string, unknown>,
    tasks: (() => PromiseOrValue<void>)[],
  ): void {
    for (const key of Object.keys(object)) {
      const value = object[key]
      if (typeof value !== "object" || value === null) {
        continue
      }
      if (!(value as TypedValue).__jsrType) {
        this._decodeAny(value, tasks)
        continue
      }
      this._decodeTyped(
        value as TypedValue,
        (v) => assign(object, key, v),
        tasks,
      )
    }
  }

  private _decodeArray(
    array: unknown[],
    tasks: (() => PromiseOrValue<void>)[],
  ): void {
    for (let i = 0; i < array.length; i++) {
      const item = array[i]
      if (typeof item !== "object" || item === null) {
        continue
      }
      if (!(item as TypedValue).__jsrType) {
        this._decodeAny(item, tasks)
        continue
      }
      this._decodeTyped(
        item as TypedValue,
        (v) => {
          array[i] = v
        },
        tasks,
      )
    }
  }

  private _decodeAny(value: object, tasks: (() => PromiseOrValue<void>)[]) {
    if (Array.isArray(value)) {
      this._decodeArray(value, tasks)
    } else {
      this._decodeObject(value as Record<string, unknown>, tasks)
    }
  }

  private _decodeTyped(
    typed: TypedValue,
    set: (value: unknown) => void,
    tasks: (() => PromiseOrValue<void>)[],
  ): void {
    const mapper = this.getMapper(typed.__jsrType)
    if (mapper === undefined) {
      this._onUnknownType(typed.__jsrType)
      return
    }
    tasks.push(() => thenValue(mapper.deserialize(typed.__jsrData), set))
  }
}

export class DateMapper implements TypeMapper<Date> {
  canSerialize(value: unknown): value is Date {
    return value instanceof Date
  }

  serialize(value: Date): number {
    return value.getTime()
  }

  deserialize(value: unknown): Date {
    return value == null
      ? (undefined as unknown as Date)
      : new Date(value as number)
  }
}

/**
 * Bytes as standard Base64 with padding, under the type name `buffer`, the way most JSON serializers
 * write byte arrays. Register it with `peer.setTypeMapper("buffer", new BufferMapper())`. Decodes to a
 * `Uint8Array`
 */
export class BufferMapper implements TypeMapper<Uint8Array> {
  canSerialize(value: unknown): value is Uint8Array {
    return value instanceof Uint8Array
  }

  serialize(value: Uint8Array): string {
    let binary = ""
    const chunk = 0x8000
    for (let i = 0; i < value.length; i += chunk) {
      binary += String.fromCharCode(...value.subarray(i, i + chunk))
    }
    return btoa(binary)
  }

  deserialize(value: unknown): Uint8Array {
    if (value == null) {
      return undefined as unknown as Uint8Array
    }
    const binary = atob(value as string)
    const bytes = new Uint8Array(binary.length)
    for (let i = 0; i < binary.length; i++) {
      bytes[i] = binary.charCodeAt(i)
    }
    return bytes
  }
}

function isWalkableRoot(value: unknown): boolean {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    !(value instanceof ArrayBuffer) &&
    !ArrayBuffer.isView(value)
  )
}

function isMappable(value: unknown): boolean {
  if (typeof value === "object") {
    return value !== null
  }
  return typeof value === "function"
}

function tryMap(
  value: unknown,
  key: string,
  mappers: [string, TypeMapper][],
  tasks: (() => PromiseOrValue<void>)[],
): TypedValue | undefined {
  for (const [type, mapper] of mappers) {
    if (!mapper.canSerialize(value)) {
      continue
    }
    const typed: TypedValue = { __jsrType: type, __jsrData: undefined }
    tasks.push(() =>
      thenValue(mapper.serialize(value, key), (data) => {
        typed.__jsrData = data
      }),
    )
    return typed
  }
  return undefined
}

function encodeObject(
  object: Record<string, unknown>,
  mappers: [string, TypeMapper][],
  tasks: (() => PromiseOrValue<void>)[],
): Record<string, unknown> {
  let copy: Record<string, unknown> | undefined
  for (const key of Object.keys(object)) {
    const value = object[key]
    if (!isMappable(value)) {
      continue
    }
    let next: unknown
    if (Array.isArray(value)) {
      next = encodeArray(value, mappers, tasks)
    } else {
      next = tryMap(value, key, mappers, tasks)
      if (next === undefined) {
        next = walkObject(value, mappers, tasks)
      }
    }
    if (next !== value) {
      copy ??= shallowCopy(object)
      assign(copy, key, next)
    }
  }
  return copy ?? object
}

function encodeArray(
  array: unknown[],
  mappers: [string, TypeMapper][],
  tasks: (() => PromiseOrValue<void>)[],
): unknown[] {
  let copy: unknown[] | undefined
  for (let i = 0; i < array.length; i++) {
    const item = array[i]
    if (!isMappable(item)) {
      continue
    }
    let next: unknown = tryMap(item, i.toString(), mappers, tasks)
    if (next === undefined) {
      next = Array.isArray(item)
        ? encodeArray(item, mappers, tasks)
        : walkObject(item, mappers, tasks)
    }
    if (next !== item) {
      copy ??= array.slice()
      copy[i] = next
    }
  }
  return copy ?? array
}

function walkObject(
  value: unknown,
  mappers: [string, TypeMapper][],
  tasks: (() => PromiseOrValue<void>)[],
): unknown {
  if (
    typeof value !== "object" ||
    value instanceof ArrayBuffer ||
    ArrayBuffer.isView(value)
  ) {
    return value
  }
  return encodeObject(value as Record<string, unknown>, mappers, tasks)
}

function shallowCopy(object: Record<string, unknown>): Record<string, unknown> {
  const prototype = Object.getPrototypeOf(object)
  if (prototype === Object.prototype || prototype === null) {
    return { ...object }
  }
  return Object.assign(Object.create(prototype), object)
}

function assign(object: Record<string, unknown>, key: string, value: unknown) {
  if (key === "__proto__") {
    Object.defineProperty(object, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    })
    return
  }
  object[key] = value
}
