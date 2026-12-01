declare const types: unique symbol

/**
 * A type carried by a contract: it exists only for TypeScript
 */
export interface TypeDef<T> {
  readonly kind: "type"
  readonly [types]?: T
}

export interface RequestDef<P = unknown, R = unknown> {
  readonly kind: "request"
  readonly [types]?: { params: P; result: R }
}

export interface NotificationDef<P = unknown> {
  readonly kind: "notification"
  readonly [types]?: { params: P }
}

export interface MethodDef<P = unknown, R = unknown> {
  readonly kind: "method"
  readonly [types]?: { params: P; result: R }
}

export interface EventOptions {
  /**
   * The acceptor keeps the last value and sends it to every new subscriber
   */
  readonly sticky?: boolean
  /**
   * The value is bytes and travels as a binary frame
   */
  readonly binary?: boolean
  /**
   * The value may be dropped when the channel is congested; it does not use stream credits
   */
  readonly lossy?: boolean
}

export interface EventDef<T = unknown> {
  readonly kind: "event"
  readonly options: Required<EventOptions>
  readonly [types]?: { value: T }
}

export interface StreamDef<
  P = unknown,
  M extends Record<string, MethodDef<unknown, unknown>> = Record<
    string,
    MethodDef<unknown, unknown>
  >,
  E extends Record<string, EventDef<unknown>> = Record<
    string,
    EventDef<unknown>
  >,
> {
  readonly kind: "stream"
  readonly methods: M
  readonly events: E
  readonly [types]?: { params: P }
}

export interface Contract<
  Rq extends Record<string, RequestDef<unknown, unknown>> = Record<
    string,
    RequestDef<unknown, unknown>
  >,
  N extends Record<string, NotificationDef<unknown>> = Record<
    string,
    NotificationDef<unknown>
  >,
  S extends Record<
    string,
    StreamDef<
      unknown,
      Record<string, MethodDef<unknown, unknown>>,
      Record<string, EventDef<unknown>>
    >
  > = Record<
    string,
    StreamDef<
      unknown,
      Record<string, MethodDef<unknown, unknown>>,
      Record<string, EventDef<unknown>>
    >
  >,
> {
  readonly kind: "contract"
  readonly requests: Rq
  readonly notifications: N
  readonly streams: S
}

export type ParamsOf<T> = T extends { readonly [types]?: { params: infer P } }
  ? P
  : never

export type ResultOf<T> = T extends { readonly [types]?: { result: infer R } }
  ? R
  : never

export type EventValue<T> = T extends { readonly [types]?: { value: infer V } }
  ? V
  : never

/**
 * Members every stream handle has; a stream method cannot take these names
 */
export const reservedStreamMembers: readonly [
  "state",
  "alive",
  "onClose",
  "closed",
  "close",
  "dispose",
  "then",
] = Object.freeze([
  "state",
  "alive",
  "onClose",
  "closed",
  "close",
  "dispose",
  "then",
] as const)

/**
 * Names of the optional hooks of a stream implementation; a stream method cannot take these names
 */
export const streamImplementationHooks: readonly [
  "subscribed",
  "unsubscribed",
  "dispose",
] = Object.freeze(["subscribed", "unsubscribed", "dispose"] as const)

export type ReservedStreamMember =
  | (typeof reservedStreamMembers)[number]
  | (typeof streamImplementationHooks)[number]

type InvalidName = `${string}${"-" | "_" | " " | "."}${string}`

type InvalidMethodName<K> = K extends ReservedStreamMember
  ? true
  : K extends `on${infer Rest}`
    ? Rest extends ""
      ? false
      : Rest extends Capitalize<Rest>
        ? true
        : false
    : false

/**
 * Maps every stream method with a reserved name, or a name that reads as an event (`onX`), to `never`
 */
export type ValidateMethods<M> = {
  [K in keyof M]: InvalidMethodName<K> extends true ? never : M[K]
}

/**
 * Maps every event that is not camelCase, or is named `close`, to `never`
 */
export type ValidateEvents<E> = {
  [K in keyof E]: K extends "close"
    ? never
    : K extends string
      ? K extends Uncapitalize<K>
        ? K extends InvalidName
          ? never
          : E[K]
        : never
      : never
}

type InvalidContractName<K> = K extends "then"
  ? true
  : K extends `$${string}` | `rpc.${string}` | "func" | `func.${string}`
    ? true
    : false

/**
 * Maps every request, notification or stream with a reserved name to `never`
 */
export type ValidateNames<T> = {
  [K in keyof T]: InvalidContractName<K> extends true ? never : T[K]
}

const typeDefinition: TypeDef<unknown> = Object.freeze({ kind: "type" })

/**
 * Names a type in a contract, such as the params of a stream
 */
export function type<T>(): TypeDef<T> {
  return typeDefinition as TypeDef<T>
}

export function request<P = void, R = void>(): RequestDef<P, R> {
  return Object.freeze({ kind: "request" })
}

export function notification<P = void>(): NotificationDef<P> {
  return Object.freeze({ kind: "notification" })
}

export function method<P = void, R = void>(): MethodDef<P, R> {
  return Object.freeze({ kind: "method" })
}

/**
 * An event of a stream. Binary events carry an `ArrayBuffer`: `event<ArrayBuffer>({ binary: true })`
 */
export function event<T = void>(options?: EventOptions): EventDef<T> {
  return Object.freeze({
    kind: "event",
    options: Object.freeze({
      sticky: options?.sticky ?? false,
      binary: options?.binary ?? false,
      lossy: options?.lossy ?? false,
    }),
  })
}

export function stream<
  P = void,
  M extends Record<string, MethodDef<unknown, unknown>> = Record<never, never>,
  E extends Record<string, EventDef<unknown>> = Record<never, never>,
>(definition: {
  params?: TypeDef<P>
  methods?: M & NoInfer<ValidateMethods<M>>
  events?: E & NoInfer<ValidateEvents<E>>
}): StreamDef<P, M, E> {
  const methods = { ...definition.methods } as unknown as M
  const events = { ...definition.events } as unknown as E
  for (const name of Object.keys(methods)) {
    assertMethodName(name)
    assertKind(methods[name], "method", name)
  }
  for (const name of Object.keys(events)) {
    assertEventName(name)
    assertKind(events[name], "event", name)
  }
  return Object.freeze({
    kind: "stream",
    methods: Object.freeze(methods),
    events: Object.freeze(events),
  })
}

export function contract<
  Rq extends Record<string, RequestDef<unknown, unknown>> = Record<
    never,
    never
  >,
  N extends Record<string, NotificationDef<unknown>> = Record<never, never>,
  S extends Record<
    string,
    StreamDef<
      unknown,
      Record<string, MethodDef<unknown, unknown>>,
      Record<string, EventDef<unknown>>
    >
  > = Record<never, never>,
>(definition: {
  requests?: Rq & NoInfer<ValidateNames<Rq>>
  notifications?: N & NoInfer<ValidateNames<N>>
  streams?: S & NoInfer<ValidateNames<S>>
}): Contract<Rq, N, S> {
  const requests = { ...definition.requests } as unknown as Rq
  const notifications = { ...definition.notifications } as unknown as N
  const streams = { ...definition.streams } as unknown as S
  const names = new Set<string>()
  const add = (group: Record<string, { kind: string }>, kind: string) => {
    for (const name of Object.keys(group)) {
      assertContractName(name)
      assertKind(group[name], kind, name)
      if (names.has(name)) {
        throw new TypeError(`"${name}" is declared twice in the contract`)
      }
      names.add(name)
    }
  }
  add(requests, "request")
  add(notifications, "notification")
  add(streams, "stream")
  return Object.freeze({
    kind: "contract",
    requests: Object.freeze(requests),
    notifications: Object.freeze(notifications),
    streams: Object.freeze(streams),
  })
}

const reservedMethodNames = new Set<string>([
  ...reservedStreamMembers,
  ...streamImplementationHooks,
])

/**
 * Throws when `name` cannot be a stream method: a built-in member of a handle, a hook of an
 * implementation, a name starting with `_`, or a name that reads as an event (`onX`)
 */
export function assertMethodName(name: string): void {
  if (
    reservedMethodNames.has(name) ||
    /^on[A-Z0-9]/.test(name) ||
    !/^[A-Za-z$][\w$]*$/.test(name)
  ) {
    throw new TypeError(`"${name}" cannot be a stream method name`)
  }
}

/**
 * Throws when `name` cannot be a stream event: event names are camelCase and `close` is taken by
 * the built-in `onClose`
 */
export function assertEventName(name: string): void {
  if (name === "close" || !/^[a-z][a-zA-Z0-9]*$/.test(name)) {
    throw new TypeError(`"${name}" cannot be a stream event name`)
  }
}

export function assertContractName(name: string): void {
  if (
    name === "" ||
    name === "then" ||
    name === "func" ||
    name.startsWith("$") ||
    name.startsWith("rpc.") ||
    name.startsWith("func.") ||
    name.indexOf("\n") !== -1
  ) {
    throw new TypeError(`"${name}" cannot be a contract member name`)
  }
}

function assertKind(value: unknown, kind: string, name: string) {
  if ((value as { kind?: string } | undefined)?.kind !== kind) {
    throw new TypeError(`"${name}" must be declared with ${kind}()`)
  }
}

export function eventName(handleMember: string): string | undefined {
  if (!/^on[A-Z0-9]/.test(handleMember)) {
    return undefined
  }
  return handleMember.charAt(2).toLowerCase() + handleMember.slice(3)
}

export function eventHandleMember(event: string): string {
  return `on${event.charAt(0).toUpperCase()}${event.slice(1)}`
}
