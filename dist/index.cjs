"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __defNormalProp = (obj, key, value) => key in obj ? __defProp(obj, key, { enumerable: true, configurable: true, writable: true, value }) : obj[key] = value;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);
var __publicField = (obj, key, value) => __defNormalProp(obj, typeof key !== "symbol" ? key + "" : key, value);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  BufferMapper: () => BufferMapper,
  CallbackMapper: () => CallbackMapper,
  CloseCodes: () => CloseCodes,
  Codec: () => Codec,
  DateMapper: () => DateMapper,
  ErrorCodes: () => ErrorCodes,
  Methods: () => Methods,
  Peer: () => Peer2,
  StreamClosedError: () => StreamClosedError,
  callbackMethodPrefix: () => callbackMethodPrefix,
  contract: () => contract,
  dataChannelChannel: () => dataChannelChannel,
  decodeBinaryFrame: () => decodeBinaryFrame,
  encodeBinaryFrame: () => encodeBinaryFrame,
  event: () => event,
  initPeer: () => initPeer,
  isBinary: () => isBinary,
  isTypedValue: () => isTypedValue,
  method: () => method,
  notification: () => notification,
  request: () => request,
  reservedStreamMembers: () => reservedStreamMembers,
  reservedTypeNames: () => reservedTypeNames,
  splitDuplexChannel: () => splitDuplexChannel,
  stream: () => stream,
  streamImplementationHooks: () => streamImplementationHooks,
  type: () => type,
  webSocketChannel: () => webSocketChannel
});
module.exports = __toCommonJS(index_exports);

// src/peer.ts
var import_disposiq2 = require("@tioniq/disposiq");
var import_eventiq4 = require("@tioniq/eventiq");
var rpc = __toESM(require("@tioniq/json-rpc"), 1);

// src/binary.ts
var newLine = 10;
var textEncoder = new TextEncoder();
var textDecoder = new TextDecoder("utf-8");
function isBinary(value) {
  return value instanceof ArrayBuffer || ArrayBuffer.isView(value) || typeof SharedArrayBuffer !== "undefined" && value instanceof SharedArrayBuffer;
}
function toBytes(data) {
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return new Uint8Array(data);
}
function encodeBinaryFrame(method2, ...parts) {
  if (method2.indexOf("\n") !== -1) {
    throw new Error("Method name cannot contain newline characters");
  }
  const prefix = textEncoder.encode(`${method2}
`);
  let length = prefix.length;
  for (const part of parts) {
    length += part.length;
  }
  const frame = new Uint8Array(length);
  frame.set(prefix, 0);
  let offset = prefix.length;
  for (const part of parts) {
    frame.set(part, offset);
    offset += part.length;
  }
  return frame.buffer;
}
function decodeBinaryFrame(frame) {
  const bytes = new Uint8Array(frame);
  const index = bytes.indexOf(newLine);
  if (index === -1) {
    return void 0;
  }
  return {
    method: textDecoder.decode(bytes.subarray(0, index)),
    payload: bytes.slice(index + 1).buffer
  };
}
function encodeStreamEventHeader(streamId, flags, event2) {
  const name = textEncoder.encode(event2);
  if (name.length > 255) {
    throw new Error("Event name is too long");
  }
  const header = new Uint8Array(6 + name.length);
  const view = new DataView(header.buffer);
  view.setUint32(0, streamId);
  view.setUint8(4, flags);
  view.setUint8(5, name.length);
  header.set(name, 6);
  return header;
}
function decodeStreamEventPayload(payload) {
  if (payload.byteLength < 6) {
    return void 0;
  }
  const view = new DataView(payload);
  const nameLength = view.getUint8(5);
  if (payload.byteLength < 6 + nameLength) {
    return void 0;
  }
  return {
    streamId: view.getUint32(0),
    flags: view.getUint8(4),
    event: textDecoder.decode(new Uint8Array(payload, 6, nameLength)),
    data: payload.slice(6 + nameLength)
  };
}
function encodeBinaryReference(reference) {
  const header = new Uint8Array(4);
  new DataView(header.buffer).setUint32(0, reference);
  return header;
}
function decodeBinaryReferencePayload(payload) {
  if (payload.byteLength < 4) {
    return void 0;
  }
  return {
    reference: new DataView(payload).getUint32(0),
    data: payload.slice(4)
  };
}

// src/binary-references.ts
var BinaryReferences = class {
  constructor(send) {
    __publicField(this, "_send");
    __publicField(this, "_received", /* @__PURE__ */ new Map());
    __publicField(this, "_waiting", /* @__PURE__ */ new Map());
    __publicField(this, "_next", 0);
    this._send = send;
  }
  canSerialize(value) {
    return isBinary(value);
  }
  serialize(value) {
    this._next = this._next >= 4294967295 ? 1 : this._next + 1;
    const reference = this._next;
    this._send(reference, toBytes(value));
    return { ref: reference };
  }
  deserialize(value) {
    const reference = value?.ref;
    if (typeof reference !== "number") {
      throw new Error("Invalid binary reference");
    }
    return this._take(reference);
  }
  receive(reference, data) {
    const waiter = this._waiting.get(reference);
    if (waiter !== void 0) {
      this._waiting.delete(reference);
      waiter.resolve(data);
      return;
    }
    this._received.set(reference, data);
  }
  /**
   * Fails every waiting reference and drops every unclaimed frame
   */
  clear(error) {
    this._received.clear();
    const waiting = Array.from(this._waiting.values());
    this._waiting.clear();
    for (const waiter of waiting) {
      waiter.reject(error);
    }
  }
  get pending() {
    return this._received.size + this._waiting.size;
  }
  _take(reference) {
    const data = this._received.get(reference);
    for (const key of this._received.keys()) {
      if (key <= reference) {
        this._received.delete(key);
      }
    }
    if (data !== void 0) {
      return data;
    }
    return new Promise((resolve, reject) => {
      this._waiting.set(reference, { resolve, reject });
    });
  }
};

// src/callbacks.ts
var import_json_rpc = require("@tioniq/json-rpc");

// src/protocol.ts
var Methods = Object.freeze({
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
  binary: "$binary"
});
var callbackMethodPrefix = "func.";
var CloseCodes = Object.freeze({
  /** Closed on purpose by either side */
  normal: 1e3,
  /** The connection under the stream closed */
  abnormal: 1006,
  /** The stream failed */
  error: 1011
});
var ErrorCodes = Object.freeze({
  /** The stream id is unknown or the stream is already closed */
  streamClosed: -32010
});

// src/utils.ts
function isPromise(value) {
  return value instanceof Promise;
}
function thenValue(value, fn) {
  if (isPromise(value)) {
    return value.then(fn);
  }
  return fn(value);
}
function runSequentially(tasks, from = 0) {
  for (let i = from; i < tasks.length; i++) {
    const result = tasks[i]();
    if (isPromise(result)) {
      return result.then(() => runSequentially(tasks, i + 1));
    }
  }
}
function noop() {
}
function uuid() {
  const cryptoObject = globalThis.crypto;
  if (typeof cryptoObject?.randomUUID === "function") {
    return cryptoObject.randomUUID();
  }
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = Math.random() * 16 | 0;
    const v = c === "x" ? r : r & 3 | 8;
    return v.toString(16);
  });
}
function abortReason(signal) {
  if (signal.reason !== void 0) {
    return signal.reason;
  }
  const error = new Error("The operation was aborted");
  error.name = "AbortError";
  return error;
}
function raceAbort(promise, signal, onAbort) {
  if (!signal) {
    return promise;
  }
  if (signal.aborted) {
    onAbort?.();
    return Promise.reject(abortReason(signal));
  }
  return new Promise((resolve, reject) => {
    const listener = () => {
      onAbort?.();
      reject(abortReason(signal));
    };
    signal.addEventListener("abort", listener, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", listener);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", listener);
        reject(error);
      }
    );
  });
}

// src/callbacks.ts
var CallbackMapper = class {
  constructor(peer, logger) {
    __publicField(this, "_peer");
    __publicField(this, "_logger");
    __publicField(this, "_registrations", /* @__PURE__ */ new Map());
    this._peer = peer;
    this._logger = logger;
  }
  get size() {
    let size = 0;
    for (const registrations of this._registrations.values()) {
      size += registrations.size;
    }
    return size;
  }
  canSerialize(value) {
    return typeof value === "function";
  }
  serialize(value, key) {
    const id = uuid();
    const method2 = callbackMethodPrefix + id;
    const subscription = this._peer.onNotification(method2).subscribe((argument) => {
      const result = value(argument);
      if (isPromise(result)) {
        result.catch(
          (e) => this._logger.error("Callback failed", { method: method2, error: e })
        );
      }
    });
    let registrations = this._registrations.get(value);
    if (registrations === void 0) {
      registrations = /* @__PURE__ */ new Map();
      this._registrations.set(value, registrations);
    }
    registrations.set(method2, subscription);
    return {
      uuid: id,
      argumentCount: value.length,
      functionName: value.name,
      paramName: key
    };
  }
  deserialize(value) {
    if (value == null) {
      return void 0;
    }
    const method2 = callbackMethodPrefix + value.uuid;
    const peer = this._peer;
    const logger = this._logger;
    return (argument) => peer.notify(method2, argument).catch((e) => {
      if (e instanceof import_json_rpc.ConnectionClosedException) {
        return;
      }
      logger.error("Calling a remote callback failed", { method: method2, error: e });
    });
  }
  /**
   * Releases every registration of `callback`. Returns how many there were
   */
  release(callback) {
    const registrations = this._registrations.get(callback);
    if (registrations === void 0) {
      return 0;
    }
    this._registrations.delete(callback);
    for (const [method2, subscription] of registrations) {
      subscription.dispose();
      this._peer._dropNotification(method2);
    }
    return registrations.size;
  }
  releaseAll() {
    for (const callback of Array.from(this._registrations.keys())) {
      this.release(callback);
    }
  }
};

// src/channel.ts
var import_eventiq = require("@tioniq/eventiq");
function splitDuplexChannel(channel) {
  const text = {
    onMessage: channel.onMessage.where((m) => typeof m === "string").map((m) => m),
    send: (message) => channel.send(message),
    get onClose() {
      return channel.onClose;
    },
    get onOpen() {
      return channel.onOpen;
    },
    get isOpen() {
      return channel.isOpen;
    },
    close: channel.close ? (code, reason) => channel.close?.(code, reason) : void 0,
    get bufferedAmount() {
      return channel.bufferedAmount;
    }
  };
  const binary = {
    onMessage: channel.onMessage.where((m) => typeof m !== "string").map((m) => m),
    send: (message) => channel.send(message),
    get isOpen() {
      return channel.isOpen;
    },
    get bufferedAmount() {
      return channel.bufferedAmount;
    }
  };
  return [text, binary];
}
function webSocketChannel(socket) {
  return eventTargetChannel(socket, {
    isOpen: () => socket.readyState === 1,
    send: (message) => socket.send(message),
    close: (code, reason) => socket.close(code, reason),
    closeEvent: (event2) => ({ code: event2?.code, reason: event2?.reason })
  });
}
function dataChannelChannel(channel) {
  return eventTargetChannel(channel, {
    isOpen: () => channel.readyState === "open",
    send: (message) => channel.send(message),
    close: () => channel.close(),
    closeEvent: () => ({})
  });
}
function eventTargetChannel(target, options) {
  target.binaryType = "arraybuffer";
  const onMessage = new import_eventiq.EventDispatcher();
  const onClose = new import_eventiq.EventDispatcher();
  const onOpen = new import_eventiq.EventDispatcher();
  let closed = false;
  target.addEventListener("message", (event2) => {
    const data = event2.data;
    if (typeof data === "string") {
      onMessage.dispatch(data);
      return;
    }
    if (isBinary(data)) {
      onMessage.dispatch(
        data instanceof ArrayBuffer ? data : toBytes(data).slice().buffer
      );
      return;
    }
    if (typeof Blob !== "undefined" && data instanceof Blob) {
      data.arrayBuffer().then((buffer) => onMessage.dispatch(buffer));
    }
  });
  target.addEventListener("close", (event2) => {
    if (closed) {
      return;
    }
    closed = true;
    onClose.dispatch(options.closeEvent(event2));
  });
  target.addEventListener("open", () => onOpen.dispatch());
  target.addEventListener("error", () => {
  });
  return {
    onMessage,
    onClose,
    onOpen,
    get isOpen() {
      return options.isOpen();
    },
    get bufferedAmount() {
      return target.bufferedAmount;
    },
    send: options.send,
    close: options.close
  };
}

// src/codec.ts
var reservedTypeNames = Object.freeze([
  "error",
  "request",
  "response",
  "notification",
  "binary",
  "id",
  "method",
  "func"
]);
function isTypedValue(value) {
  return typeof value === "object" && value !== null && typeof value.__jsrType === "string";
}
var Codec = class {
  constructor(options) {
    __publicField(this, "_mappers", /* @__PURE__ */ new Map());
    __publicField(this, "_fallback");
    __publicField(this, "_onUnknownType");
    this._fallback = options?.fallback;
    this._onUnknownType = options?.onUnknownType ?? (() => {
    });
  }
  setMapper(type2, mapper) {
    this._mappers.set(type2, mapper);
  }
  getMapper(type2) {
    const mapper = this._mappers.get(type2);
    if (mapper !== void 0) {
      return mapper;
    }
    if (this._fallback !== void 0 && this._fallback[0] === type2) {
      return this._fallback[1];
    }
    return void 0;
  }
  encode(value) {
    if (!isWalkableRoot(value)) {
      return value;
    }
    const mappers = Array.from(this._mappers);
    if (this._fallback !== void 0) {
      mappers.push(this._fallback);
    }
    const tasks = [];
    const result = encodeObject(
      value,
      mappers,
      tasks
    );
    return thenValue(runSequentially(tasks), () => result);
  }
  /**
   * Replaces the mapped values inside `value` in place. `value` must be freshly parsed data
   */
  decode(value) {
    if (!isWalkableRoot(value)) {
      return value;
    }
    const tasks = [];
    this._decodeObject(value, tasks);
    return thenValue(runSequentially(tasks), () => value);
  }
  _decodeObject(object, tasks) {
    for (const key of Object.keys(object)) {
      const value = object[key];
      if (typeof value !== "object" || value === null) {
        continue;
      }
      if (!value.__jsrType) {
        this._decodeAny(value, tasks);
        continue;
      }
      this._decodeTyped(
        value,
        (v) => assign(object, key, v),
        tasks
      );
    }
  }
  _decodeArray(array, tasks) {
    for (let i = 0; i < array.length; i++) {
      const item = array[i];
      if (typeof item !== "object" || item === null) {
        continue;
      }
      if (!item.__jsrType) {
        this._decodeAny(item, tasks);
        continue;
      }
      this._decodeTyped(
        item,
        (v) => {
          array[i] = v;
        },
        tasks
      );
    }
  }
  _decodeAny(value, tasks) {
    if (Array.isArray(value)) {
      this._decodeArray(value, tasks);
    } else {
      this._decodeObject(value, tasks);
    }
  }
  _decodeTyped(typed, set, tasks) {
    const mapper = this.getMapper(typed.__jsrType);
    if (mapper === void 0) {
      this._onUnknownType(typed.__jsrType);
      return;
    }
    tasks.push(() => thenValue(mapper.deserialize(typed.__jsrData), set));
  }
};
var DateMapper = class {
  canSerialize(value) {
    return value instanceof Date;
  }
  serialize(value) {
    return value.getTime();
  }
  deserialize(value) {
    return value == null ? void 0 : new Date(value);
  }
};
var BufferMapper = class {
  canSerialize(value) {
    return value instanceof Uint8Array;
  }
  serialize(value) {
    let binary = "";
    const chunk = 32768;
    for (let i = 0; i < value.length; i += chunk) {
      binary += String.fromCharCode(...value.subarray(i, i + chunk));
    }
    return btoa(binary);
  }
  deserialize(value) {
    if (value == null) {
      return void 0;
    }
    const binary = atob(value);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      bytes[i] = binary.charCodeAt(i);
    }
    return bytes;
  }
};
function isWalkableRoot(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value) && !(value instanceof ArrayBuffer) && !ArrayBuffer.isView(value);
}
function isMappable(value) {
  if (typeof value === "object") {
    return value !== null;
  }
  return typeof value === "function";
}
function tryMap(value, key, mappers, tasks) {
  for (const [type2, mapper] of mappers) {
    if (!mapper.canSerialize(value)) {
      continue;
    }
    const typed = { __jsrType: type2, __jsrData: void 0 };
    tasks.push(
      () => thenValue(mapper.serialize(value, key), (data) => {
        typed.__jsrData = data;
      })
    );
    return typed;
  }
  return void 0;
}
function encodeObject(object, mappers, tasks) {
  let copy;
  for (const key of Object.keys(object)) {
    const value = object[key];
    if (!isMappable(value)) {
      continue;
    }
    let next;
    if (Array.isArray(value)) {
      next = encodeArray(value, mappers, tasks);
    } else {
      next = tryMap(value, key, mappers, tasks);
      if (next === void 0) {
        next = walkObject(value, mappers, tasks);
      }
    }
    if (next !== value) {
      copy ?? (copy = shallowCopy(object));
      assign(copy, key, next);
    }
  }
  return copy ?? object;
}
function encodeArray(array, mappers, tasks) {
  let copy;
  for (let i = 0; i < array.length; i++) {
    const item = array[i];
    if (!isMappable(item)) {
      continue;
    }
    let next = tryMap(item, i.toString(), mappers, tasks);
    if (next === void 0) {
      next = Array.isArray(item) ? encodeArray(item, mappers, tasks) : walkObject(item, mappers, tasks);
    }
    if (next !== item) {
      copy ?? (copy = array.slice());
      copy[i] = next;
    }
  }
  return copy ?? array;
}
function walkObject(value, mappers, tasks) {
  if (typeof value !== "object" || value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    return value;
  }
  return encodeObject(value, mappers, tasks);
}
function shallowCopy(object) {
  const prototype = Object.getPrototypeOf(object);
  if (prototype === Object.prototype || prototype === null) {
    return { ...object };
  }
  return Object.assign(Object.create(prototype), object);
}
function assign(object, key, value) {
  if (key === "__proto__") {
    Object.defineProperty(object, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true
    });
    return;
  }
  object[key] = value;
}

// src/contract.ts
var reservedStreamMembers = Object.freeze([
  "state",
  "alive",
  "onClose",
  "closed",
  "close",
  "dispose",
  "then"
]);
var streamImplementationHooks = Object.freeze(["subscribed", "unsubscribed", "dispose"]);
var typeDefinition = Object.freeze({ kind: "type" });
function type() {
  return typeDefinition;
}
function request() {
  return Object.freeze({ kind: "request" });
}
function notification() {
  return Object.freeze({ kind: "notification" });
}
function method() {
  return Object.freeze({ kind: "method" });
}
function event(options) {
  return Object.freeze({
    kind: "event",
    options: Object.freeze({
      sticky: options?.sticky ?? false,
      binary: options?.binary ?? false,
      lossy: options?.lossy ?? false
    })
  });
}
function stream(definition) {
  const methods = { ...definition.methods };
  const events = { ...definition.events };
  for (const name of Object.keys(methods)) {
    assertMethodName(name);
    assertKind(methods[name], "method", name);
  }
  for (const name of Object.keys(events)) {
    assertEventName(name);
    assertKind(events[name], "event", name);
  }
  return Object.freeze({
    kind: "stream",
    methods: Object.freeze(methods),
    events: Object.freeze(events)
  });
}
function contract(definition) {
  const requests = { ...definition.requests };
  const notifications = { ...definition.notifications };
  const streams = { ...definition.streams };
  const names = /* @__PURE__ */ new Set();
  const add = (group, kind) => {
    for (const name of Object.keys(group)) {
      assertContractName(name);
      assertKind(group[name], kind, name);
      if (names.has(name)) {
        throw new TypeError(`"${name}" is declared twice in the contract`);
      }
      names.add(name);
    }
  };
  add(requests, "request");
  add(notifications, "notification");
  add(streams, "stream");
  return Object.freeze({
    kind: "contract",
    requests: Object.freeze(requests),
    notifications: Object.freeze(notifications),
    streams: Object.freeze(streams)
  });
}
var reservedMethodNames = /* @__PURE__ */ new Set([
  ...reservedStreamMembers,
  ...streamImplementationHooks
]);
function assertMethodName(name) {
  if (reservedMethodNames.has(name) || /^on[A-Z0-9]/.test(name) || !/^[A-Za-z$][\w$]*$/.test(name)) {
    throw new TypeError(`"${name}" cannot be a stream method name`);
  }
}
function assertEventName(name) {
  if (name === "close" || !/^[a-z][a-zA-Z0-9]*$/.test(name)) {
    throw new TypeError(`"${name}" cannot be a stream event name`);
  }
}
function assertContractName(name) {
  if (name === "" || name === "then" || name === "func" || name.startsWith("$") || name.startsWith("rpc.") || name.startsWith("func.") || name.indexOf("\n") !== -1) {
    throw new TypeError(`"${name}" cannot be a contract member name`);
  }
}
function assertKind(value, kind, name) {
  if (value?.kind !== kind) {
    throw new TypeError(`"${name}" must be declared with ${kind}()`);
  }
}
function eventName(handleMember) {
  if (!/^on[A-Z0-9]/.test(handleMember)) {
    return void 0;
  }
  return handleMember.charAt(2).toLowerCase() + handleMember.slice(3);
}
function eventHandleMember(event2) {
  return `on${event2.charAt(0).toUpperCase()}${event2.slice(1)}`;
}

// src/credits.ts
function creditSize(value) {
  switch (typeof value) {
    case "string":
      return value.length + 2;
    case "number":
    case "bigint":
      return String(value).length;
    case "boolean":
      return value ? 4 : 5;
    case "object":
      break;
    default:
      return 4;
  }
  if (value === null) {
    return 4;
  }
  if (isBinary(value)) {
    return value.byteLength;
  }
  if (Array.isArray(value)) {
    let size2 = 2 + Math.max(0, value.length - 1);
    for (const item of value) {
      size2 += creditSize(item);
    }
    return size2;
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    return 16;
  }
  let size = 2;
  let entries = 0;
  for (const key in value) {
    const item = value[key];
    if (item === void 0) {
      continue;
    }
    size += key.length + 3 + creditSize(item);
    entries++;
  }
  return size + Math.max(0, entries - 1);
}

// src/errors.ts
var StreamClosedError = class extends Error {
  constructor(code, reason) {
    super(reason ? `Stream closed: ${reason}` : "Stream closed");
    __publicField(this, "code");
    __publicField(this, "reason");
    this.name = "StreamClosedError";
    this.code = code;
    this.reason = reason;
  }
};

// src/middleware.ts
function runMiddleware(middleware, call, final) {
  const dispatch = (index) => {
    try {
      if (index === middleware.length) {
        return Promise.resolve(final());
      }
      let called = false;
      return Promise.resolve(
        middleware[index](call, () => {
          if (called) {
            return Promise.reject(new Error("next() called more than once"));
          }
          called = true;
          return dispatch(index + 1);
        })
      );
    } catch (e) {
      return Promise.reject(e);
    }
  };
  return dispatch(0);
}

// src/stream-client.ts
var import_eventiq3 = require("@tioniq/eventiq");

// src/lazy-event.ts
var import_disposiq = require("@tioniq/disposiq");
var import_eventiq2 = require("@tioniq/eventiq");
var LazyEvent = class extends import_eventiq2.EventObserver {
  constructor(onFirst, onLast, onError) {
    super();
    __publicField(this, "_dispatcher", new import_eventiq2.EventSafeDispatcher());
    __publicField(this, "_count", 0);
    __publicField(this, "_generation", 0);
    __publicField(this, "_onFirst");
    __publicField(this, "_onLast");
    __publicField(this, "_onError");
    this._onFirst = onFirst;
    this._onLast = onLast;
    this._onError = onError;
  }
  get hasSubscribers() {
    return this._count > 0;
  }
  subscribe(callback) {
    const generation = this._generation;
    const subscription = this._dispatcher.subscribe((value) => callback(value));
    this._count++;
    if (this._count === 1) {
      this._onFirst();
    }
    return new import_disposiq.DisposableAction(() => {
      subscription.dispose();
      if (generation !== this._generation) {
        return;
      }
      this._count--;
      if (this._count === 0) {
        this._onLast();
      }
    });
  }
  dispatch(value) {
    this._dispatcher.dispatch(value, this._onError);
  }
  /**
   * Drops every subscription without calling `onLast`
   */
  release() {
    this._generation++;
    this._count = 0;
    this._dispatcher = new import_eventiq2.EventSafeDispatcher();
  }
};

// src/stream-client.ts
var ClientStream = class {
  constructor(peer, id, name, window) {
    __publicField(this, "id");
    __publicField(this, "name");
    __publicField(this, "state", new import_eventiq3.MutableVariable("opening"));
    __publicField(this, "closed");
    __publicField(this, "_peer");
    __publicField(this, "_window");
    __publicField(this, "_onClose", new import_eventiq3.EventSafeDispatcher());
    __publicField(this, "_events", /* @__PURE__ */ new Map());
    __publicField(this, "_pending", /* @__PURE__ */ new Set());
    __publicField(this, "_resolveClosed");
    __publicField(this, "_unacknowledged", 0);
    __publicField(this, "_ackScheduled", false);
    __publicField(this, "_detachSignal");
    this._peer = peer;
    this.id = id;
    this.name = name;
    this._window = window;
    this.closed = new Promise((resolve) => {
      this._resolveClosed = resolve;
    });
  }
  get onClose() {
    return this._onClose;
  }
  get alive() {
    return this.state.value === "open";
  }
  event(name) {
    let event2 = this._events.get(name);
    if (event2 === void 0) {
      assertEventName(name);
      event2 = new LazyEvent(
        () => this._subscription(Methods.streamSubscribe, name),
        () => this._subscription(Methods.streamUnsubscribe, name),
        (e) => this._peer._logError("Stream event listener failed", e)
      );
      this._events.set(name, event2);
    }
    return event2;
  }
  call(method2, params, options) {
    if (this.state.value !== "open") {
      return Promise.reject(new StreamClosedError(CloseCodes.normal));
    }
    return new Promise((resolve, reject) => {
      this._pending.add(reject);
      this._peer._streamCall(this, method2, params, options).then(resolve, reject).then(() => this._pending.delete(reject));
    });
  }
  close(code = CloseCodes.normal, reason) {
    if (this.state.value !== "open") {
      return;
    }
    this.state.value = "closing";
    this._peer._streamRequest(Methods.streamClose, { id: this.id, code, reason }).then(
      () => this._finish(code, reason),
      () => this._finish(code, reason)
    );
  }
  /** @internal */
  _open(signal) {
    this.state.value = "open";
    if (signal === void 0) {
      return;
    }
    const listener = () => this.close(CloseCodes.normal, "aborted");
    signal.addEventListener("abort", listener, { once: true });
    this._detachSignal = () => signal.removeEventListener("abort", listener);
  }
  /**
   * The open was aborted or failed: nobody holds a handle yet
   *
   * @internal
   */
  _abandon() {
    if (this.state.value !== "opening") {
      return;
    }
    this._finish(CloseCodes.normal, "aborted");
  }
  /**
   * Every event that arrives is counted, listened to or not; the count goes back in one `$stream.ack` once
   * the events that arrived together were delivered, so the acceptor learns what got here without either
   * side measuring anything
   *
   * @internal
   */
  _receiveEvent(event2, data) {
    if (this.state.value === "open") {
      this._events.get(event2)?.dispatch(data);
    }
    if (this._window <= 0) {
      return;
    }
    this._unacknowledged++;
    if (this._ackScheduled) {
      return;
    }
    this._ackScheduled = true;
    queueMicrotask(() => {
      this._ackScheduled = false;
      const events = this._unacknowledged;
      this._unacknowledged = 0;
      if (events > 0 && this.state.value !== "closed") {
        this._peer._notifyQuietly(Methods.streamAck, { id: this.id, events });
      }
    });
  }
  /** @internal */
  _finish(code, reason) {
    if (this.state.value === "closed") {
      return;
    }
    this.state.value = "closed";
    this._peer._streamFinished(this);
    this._detachSignal?.();
    this._detachSignal = void 0;
    for (const event2 of this._events.values()) {
      event2.release();
    }
    const error = new StreamClosedError(code, reason);
    const pending = Array.from(this._pending);
    this._pending.clear();
    for (const reject of pending) {
      reject(error);
    }
    const closeEvent = reason === void 0 ? { code } : { code, reason };
    this._onClose.dispatch(
      closeEvent,
      (e) => this._peer._logError("Stream close listener failed", e)
    );
    this._resolveClosed(closeEvent);
  }
  _subscription(method2, event2) {
    if (this.state.value !== "open") {
      return;
    }
    this._peer._notifyQuietly(method2, { id: this.id, event: event2 });
  }
};
var deniedProperties = /* @__PURE__ */ new Set([
  "then",
  "catch",
  "finally",
  "toJSON",
  "inspect",
  "$$typeof",
  "asymmetricMatch",
  ...Object.getOwnPropertyNames(Object.prototype)
]);
function isDeniedProperty(property) {
  return typeof property === "symbol" || deniedProperties.has(property);
}
function defineBuiltins(handle, stream2) {
  Object.defineProperties(handle, {
    state: { get: () => stream2.state, enumerable: true },
    alive: { get: () => stream2.alive, enumerable: true },
    onClose: { get: () => stream2.onClose, enumerable: true },
    closed: { get: () => stream2.closed, enumerable: true },
    close: {
      value: (code, reason) => stream2.close(code, reason),
      enumerable: true
    },
    dispose: { value: () => stream2.close(), enumerable: true }
  });
}
function createDefinedHandle(stream2, definition) {
  const handle = {};
  defineBuiltins(handle, stream2);
  for (const method2 of Object.keys(definition.methods)) {
    Object.defineProperty(handle, method2, {
      value: (params, options) => stream2.call(method2, params, options),
      enumerable: true
    });
  }
  for (const event2 of Object.keys(definition.events)) {
    Object.defineProperty(handle, eventHandleMember(event2), {
      get: () => stream2.event(event2),
      enumerable: true
    });
  }
  return Object.freeze(handle);
}
function createDynamicHandle(stream2) {
  const builtins = {};
  defineBuiltins(builtins, stream2);
  const methods = /* @__PURE__ */ new Map();
  return new Proxy(builtins, {
    get(target, property) {
      if (typeof property === "symbol" || isDeniedProperty(property)) {
        return void 0;
      }
      if (Object.prototype.hasOwnProperty.call(target, property)) {
        return Reflect.get(target, property);
      }
      const event2 = eventName(property);
      if (event2 !== void 0) {
        return stream2.event(event2);
      }
      let method2 = methods.get(property);
      if (method2 === void 0) {
        method2 = (params, options) => stream2.call(property, params, options);
        methods.set(property, method2);
      }
      return method2;
    },
    set() {
      return false;
    }
  });
}

// src/stream-server.ts
var defaultEventOptions = Object.freeze({
  sticky: false,
  binary: false,
  lossy: false
});
var ServerStream = class {
  constructor(peer, id, name, window, definition) {
    __publicField(this, "id");
    __publicField(this, "name");
    __publicField(this, "context");
    __publicField(this, "_peer");
    __publicField(this, "_definition");
    __publicField(this, "_abort", new AbortController());
    __publicField(this, "_subscribed", /* @__PURE__ */ new Set());
    __publicField(this, "_sticky", /* @__PURE__ */ new Map());
    __publicField(this, "_window");
    __publicField(this, "_state", "opening");
    __publicField(this, "_implementation");
    /** What went out and the opener has not acknowledged yet, oldest first: cost and when it went */
    __publicField(this, "_inFlight", []);
    __publicField(this, "_inFlightHead", 0);
    __publicField(this, "_outstanding", 0);
    __publicField(this, "_queue");
    __publicField(this, "_creditWaiter");
    this._peer = peer;
    this.id = id;
    this.name = name;
    this._window = window;
    this._definition = definition;
    const stream2 = this;
    this.context = {
      id,
      name,
      get signal() {
        return stream2._abort.signal;
      },
      get closed() {
        return stream2._state === "closed";
      },
      emit: (event2, value) => this.emit(event2, value),
      isSubscribed: (event2) => this._subscribed.has(event2),
      get inFlight() {
        return stream2.inFlight;
      },
      close: (code, reason) => this.close(code ?? CloseCodes.normal, reason, true)
    };
  }
  get signal() {
    return this._abort.signal;
  }
  get isOpen() {
    return this._state === "open";
  }
  callContext(method2) {
    return { peer: this._peer, method: method2, signal: this._abort.signal };
  }
  /**
   * Takes the implementation the handler returned. Returns `false` when the stream closed while
   * the handler ran; the implementation is disposed then
   */
  attach(implementation) {
    if (this._state === "closed") {
      this._disposeImplementation(implementation);
      return false;
    }
    this._implementation = implementation;
    this._state = "open";
    return true;
  }
  method(name) {
    const implementation = this._implementation;
    if (implementation === void 0) {
      return void 0;
    }
    if (this._definition !== void 0) {
      if (!Object.prototype.hasOwnProperty.call(this._definition.methods, name)) {
        return void 0;
      }
    } else {
      try {
        assertMethodName(name);
      } catch {
        return void 0;
      }
      if (name in Object.prototype) {
        return void 0;
      }
    }
    const fn = implementation[name];
    if (typeof fn !== "function") {
      return void 0;
    }
    return (params, context) => fn.call(implementation, params, context);
  }
  emit(event2, value) {
    if (this._state === "closed") {
      return Promise.resolve(false);
    }
    let options;
    try {
      options = this._eventOptions(event2);
    } catch (e) {
      return Promise.reject(e);
    }
    if (options.binary && !isBinary(value)) {
      return Promise.reject(new TypeError(`The event "${event2}" carries bytes`));
    }
    if (options.sticky) {
      this._sticky.set(event2, value);
    }
    if (!this._subscribed.has(event2)) {
      return Promise.resolve(false);
    }
    return this._deliver(event2, value, options);
  }
  subscribe(event2) {
    if (this._state !== "open" || this._subscribed.has(event2)) {
      return;
    }
    if (!this._isKnownEvent(event2)) {
      this._peer._logError("Subscription to an unknown stream event", {
        stream: this.name,
        event: event2
      });
      return;
    }
    this._subscribed.add(event2);
    if (this._sticky.has(event2)) {
      this._deliver(
        event2,
        this._sticky.get(event2),
        this._eventOptions(event2)
      ).catch((e) => this._peer._logError("Sticky event replay failed", e));
    }
    this._hook("subscribed", event2);
  }
  unsubscribe(event2) {
    if (this._state !== "open" || !this._subscribed.delete(event2)) {
      return;
    }
    this._hook("unsubscribed", event2);
  }
  /** Events the opener has not acknowledged: how many, their cost and how long the oldest has waited */
  get inFlight() {
    const events = this._inFlight.length - this._inFlightHead;
    const oldest = this._inFlight[this._inFlightHead];
    return {
      events,
      bytes: this._outstanding,
      oldestMs: oldest === void 0 ? 0 : Date.now() - oldest.sentAt
    };
  }
  /** The opener received `events` more of the events that went out, in their order */
  acknowledge(events) {
    if (!(events > 0)) {
      return;
    }
    const end = Math.min(
      this._inFlight.length,
      this._inFlightHead + Math.floor(events)
    );
    for (let i = this._inFlightHead; i < end; i++) {
      this._outstanding -= this._inFlight[i]?.cost ?? 0;
    }
    this._inFlightHead = end;
    if (this._inFlightHead === this._inFlight.length) {
      this._inFlight.length = 0;
      this._inFlightHead = 0;
    } else if (this._inFlightHead > 1024 && this._inFlightHead * 2 > this._inFlight.length) {
      this._inFlight.splice(0, this._inFlightHead);
      this._inFlightHead = 0;
    }
    if (this._outstanding < this._window) {
      const waiter = this._creditWaiter;
      this._creditWaiter = void 0;
      waiter?.();
    }
  }
  /**
   * Closes the stream: aborts its signal, disposes the implementation, and when `notify` is set
   * and the opener was told the stream is open, sends `$stream.closed`
   */
  close(code, reason, notify) {
    if (this._state === "closed") {
      return;
    }
    const wasOpen = this._state === "open";
    this._state = "closed";
    this._peer._streamAcceptedClosed(this);
    this._subscribed.clear();
    this._sticky.clear();
    const waiter = this._creditWaiter;
    this._creditWaiter = void 0;
    waiter?.();
    this._abort.abort();
    const implementation = this._implementation;
    this._implementation = void 0;
    if (implementation !== void 0) {
      this._disposeImplementation(implementation);
    }
    if (notify && wasOpen) {
      this._peer._notifyQuietly(Methods.streamClosed, {
        id: this.id,
        code,
        reason
      });
    }
  }
  _deliver(event2, value, options) {
    if (options.lossy) {
      if (this._peer._isCongested()) {
        return Promise.resolve(false);
      }
      return this._send(event2, value);
    }
    if (this._window <= 0) {
      return this._send(event2, value);
    }
    if (this._queue === void 0 && this._outstanding < this._window) {
      return this._send(event2, value);
    }
    const task = (this._queue ?? Promise.resolve()).then(() => this._waitForCredit()).then(() => this._send(event2, value));
    const tail = task.then(noop, noop);
    this._queue = tail;
    tail.then(() => {
      if (this._queue === tail) {
        this._queue = void 0;
      }
    });
    return task;
  }
  _waitForCredit() {
    if (this._state === "closed" || this._outstanding < this._window) {
      return void 0;
    }
    return new Promise((resolve) => {
      this._creditWaiter = resolve;
    });
  }
  /**
   * Every event that goes out is kept until the opener acknowledges it, lossy ones too, since the opener counts
   * whatever arrives; without a window the opener acknowledges nothing and nothing is kept
   */
  _send(event2, value) {
    if (this._state === "closed") {
      return Promise.resolve(false);
    }
    try {
      const sent = this._peer._sendStreamEvent(
        this.id,
        event2,
        value,
        (cost) => {
          if (this._window > 0) {
            this._inFlight.push({ cost, sentAt: Date.now() });
            this._outstanding += cost;
          }
        }
      );
      if (isPromise(sent)) {
        return sent.then(
          () => true,
          (e) => {
            this._peer._logError("Sending a stream event failed", e);
            return false;
          }
        );
      }
      return Promise.resolve(true);
    } catch (e) {
      this._peer._logError("Sending a stream event failed", e);
      return Promise.resolve(false);
    }
  }
  _eventOptions(event2) {
    const definition = this._definition?.events[event2];
    if (definition !== void 0) {
      return definition.options;
    }
    if (this._definition !== void 0) {
      throw new TypeError(`The stream "${this.name}" has no event "${event2}"`);
    }
    return defaultEventOptions;
  }
  _isKnownEvent(event2) {
    if (this._definition !== void 0) {
      return Object.prototype.hasOwnProperty.call(
        this._definition.events,
        event2
      );
    }
    try {
      assertEventName(event2);
      return true;
    } catch {
      return false;
    }
  }
  _hook(name, event2) {
    const hook = this._implementation?.[name];
    if (typeof hook !== "function") {
      return;
    }
    try {
      hook.call(this._implementation, event2);
    } catch (e) {
      this._peer._logError(`Stream ${name} hook failed`, e);
    }
  }
  _disposeImplementation(implementation) {
    try {
      implementation.dispose?.();
    } catch (e) {
      this._peer._logError("Stream dispose failed", e);
    }
  }
};

// src/peer.ts
var megabyte = 1024 * 1024;
var silentLogger = {
  error: noop,
  warn: noop,
  info: noop,
  debug: noop
};
var Peer2 = class _Peer {
  constructor(text, binary, options) {
    __publicField(this, "_rpc");
    __publicField(this, "_text");
    __publicField(this, "_binary");
    __publicField(this, "_codec");
    __publicField(this, "_callbacks");
    __publicField(this, "_references");
    __publicField(this, "_logger");
    __publicField(this, "_state");
    __publicField(this, "_onClose", new import_eventiq4.EventSafeDispatcher());
    __publicField(this, "_onGeneralError", new import_eventiq4.EventSafeDispatcher());
    __publicField(this, "_notifications", /* @__PURE__ */ new Map());
    __publicField(this, "_incoming", []);
    __publicField(this, "_outgoing", []);
    __publicField(this, "_opened", /* @__PURE__ */ new Map());
    __publicField(this, "_accepted", /* @__PURE__ */ new Map());
    __publicField(this, "_streamHandlers", /* @__PURE__ */ new Map());
    __publicField(this, "_abort", new AbortController());
    __publicField(this, "_disposables", new import_disposiq2.DisposableStore());
    __publicField(this, "_lossyThreshold");
    __publicField(this, "_streamWindow");
    __publicField(this, "_inboxTail");
    __publicField(this, "_closeEvent");
    __publicField(this, "_closed", false);
    __publicField(this, "_streamIds", 0);
    this._text = text;
    this._binary = binary;
    this._logger = options?.logger ?? silentLogger;
    this._lossyThreshold = options?.lossyThreshold ?? megabyte;
    this._streamWindow = Math.max(0, options?.streamWindow ?? megabyte);
    this._state = new import_eventiq4.MutableVariable(
      text.isOpen === false ? "connecting" : "open"
    );
    this._references = new BinaryReferences(
      (reference, data) => this._sendFrame(Methods.binary, [encodeBinaryReference(reference), data])
    );
    this._codec = new Codec({
      fallback: ["binary", this._references],
      onUnknownType: (type2) => this._logger.error("No type mapper found for type", type2)
    });
    this._callbacks = new CallbackMapper(this, this._logger);
    this._codec.setMapper("function", this._callbacks);
    this._codec.setMapper("date", new DateMapper());
    const onChannelClose = text.onClose;
    this._disposables.add(
      onChannelClose?.subscribe((event2) => {
        this._closeEvent = event2 ?? void 0;
      })
    );
    this._rpc = new rpc.Peer(text, {
      ...options,
      logger: this._logger
    });
    this._disposables.add(
      this._rpc.onClose.subscribe(() => this._handleClose()),
      text.onOpen?.subscribe(() => {
        if (!this._closed) {
          this._state.value = "open";
        }
      }),
      this._rpc.onGeneralError.subscribe(
        (error) => this._receiveGeneralError(error)
      ),
      binary?.onMessage.subscribe((frame) => this._receiveFrame(frame)),
      this._rpc.setRequestHandler(
        Methods.streamOpen,
        (raw) => this._serve(raw, (envelope) => this._acceptStream(envelope))
      ),
      this._rpc.setRequestHandler(
        Methods.streamMethod,
        (raw) => this._serve(raw, (envelope) => this._serveStreamMethod(envelope))
      ),
      this._rpc.setRequestHandler(
        Methods.streamClose,
        (raw) => this._serve(raw, (envelope) => {
          this._accepted.get(envelope.id)?.close(
            typeof envelope.code === "number" ? envelope.code : CloseCodes.normal,
            typeof envelope.reason === "string" ? envelope.reason : void 0,
            false
          );
          return {};
        })
      )
    );
    this._listen(
      Methods.streamSubscribe,
      (envelope) => this._accepted.get(envelope.id)?.subscribe(envelope.event)
    );
    this._listen(
      Methods.streamUnsubscribe,
      (envelope) => this._accepted.get(envelope.id)?.unsubscribe(envelope.event)
    );
    this._listen(
      Methods.streamAck,
      (envelope) => this._accepted.get(envelope.id)?.acknowledge(envelope.events)
    );
    this._listen(
      Methods.streamClosed,
      (envelope) => this._opened.get(envelope.id)?._finish(
        typeof envelope.code === "number" ? envelope.code : CloseCodes.normal,
        typeof envelope.reason === "string" ? envelope.reason : void 0
      )
    );
    this._listen(
      Methods.streamEvent,
      (envelope) => this._opened.get(envelope.id)?._receiveEvent(envelope.event, envelope.data)
    );
  }
  /**
   * A peer over a text channel and a binary channel, such as the two halves of one WebSocket
   */
  static fromChannels(channels, options) {
    return new _Peer(channels[0], channels[1], options);
  }
  /**
   * A peer over one ordered channel that carries both text and binary messages
   */
  static fromDuplex(channel, options) {
    const [text, binary] = splitDuplexChannel(channel);
    return new _Peer(text, binary, options);
  }
  static fromWebSocket(socket, options) {
    return _Peer.fromDuplex(webSocketChannel(socket), options);
  }
  /**
   * A peer over an RTCDataChannel. The data channel must be ordered and reliable
   */
  static fromDataChannel(channel, options) {
    return _Peer.fromDuplex(dataChannelChannel(channel), options);
  }
  get id() {
    return this._rpc.id;
  }
  get state() {
    return this._state;
  }
  get closed() {
    return this._closed;
  }
  /**
   * Fires once when the connection closes or the peer is disposed, with the channel's close code
   * and reason when it gave them
   */
  get onClose() {
    return this._onClose;
  }
  /**
   * Errors the other side sent without a request id
   */
  get onGeneralError() {
    return this._onGeneralError;
  }
  /**
   * The underlying JSON-RPC peer, for its tracer and ordinal
   */
  get rpc() {
    return this._rpc;
  }
  /**
   * How many callbacks this peer has serialized and still listens for
   */
  get callbackCount() {
    return this._callbacks.size;
  }
  /**
   * Registers a type mapper. Mappers are tried in registration order; registering a name again
   * replaces that mapper in place. `date` and `function` are registered by every peer
   */
  setTypeMapper(type2, mapper) {
    if (reservedTypeNames.includes(type2)) {
      throw new TypeError(`"${type2}" is a reserved type name`);
    }
    this._codec.setMapper(type2, mapper);
  }
  /**
   * Stops listening for the callback's `func.<uuid>` notifications, for every time it was sent.
   * Returns how many registrations were released. All of them are released when the peer closes
   */
  releaseCallback(callback) {
    return this._callbacks.release(callback);
  }
  /**
   * Adds middleware around every incoming request, notification, stream open and stream method
   * call. Middleware runs in the order it was added
   */
  use(middleware) {
    return addTo(this._incoming, middleware);
  }
  /**
   * Adds middleware around every outgoing request, notification, stream open and stream method
   * call
   */
  useOutgoing(middleware) {
    return addTo(this._outgoing, middleware);
  }
  /**
   * Sends a request and resolves with its decoded result. Bytes as params travel on the binary
   * channel
   */
  request(method2, params, options) {
    const call = this._call(
      "outgoing",
      "request",
      method2,
      params,
      options?.signal
    );
    return this._runOutgoing(
      call,
      () => this._sendRequest(
        call.method,
        call.params,
        call.signal,
        options?.timeout
      )
    );
  }
  /**
   * Sends a notification. Bytes as params are sent as a binary notification
   */
  notify(method2, params) {
    const call = this._call(
      "outgoing",
      "notification",
      method2,
      params,
      void 0
    );
    return this._runOutgoing(
      call,
      () => this._sendNotification(call.method, call.params)
    ).then(noop);
  }
  /**
   * Sends a binary notification: the method name, `\n`, then the bytes
   */
  sendBinary(method2, data) {
    try {
      if (typeof Blob !== "undefined" && data instanceof Blob) {
        return data.arrayBuffer().then((buffer) => this._sendFrame(method2, [new Uint8Array(buffer)]));
      }
      return Promise.resolve(
        this._sendFrame(method2, [toBytes(data)])
      );
    } catch (e) {
      return Promise.reject(e);
    }
  }
  /**
   * Opens a stream by name. The handle's `on<Event>` members are events and its other members are
   * methods
   */
  openStream(name, params, options) {
    return this._openStream(name, params, options, void 0);
  }
  onNotification(method2, listener) {
    let entry = this._notifications.get(method2);
    if (entry === void 0) {
      entry = {
        dispatcher: new import_eventiq4.EventSafeDispatcher(),
        subscription: this._rpc.onNotification(method2).subscribe(
          (raw) => this._receive(
            () => this._decodeRoot(raw),
            (params) => this._deliverNotification(method2, params)
          )
        )
      };
      this._notifications.set(method2, entry);
    }
    return listener === void 0 ? entry.dispatcher : entry.dispatcher.subscribe(listener);
  }
  /**
   * Binary notifications sent with `method`
   */
  onBinary(method2) {
    return this.onNotification(method2).where((params) => params instanceof ArrayBuffer).map((params) => params);
  }
  /**
   * Serves requests for `method`. The handler's result is the response; `undefined` answers with
   * `null`. Bytes as the result travel on the binary channel
   */
  handle(method2, handler) {
    return this._rpc.setRequestHandler(
      method2,
      (raw, _id, _method, context) => this._serveRequest(
        method2,
        raw,
        handler,
        context.signal
      )
    );
  }
  /**
   * Serves the stream `name`. The handler returns the stream's implementation: its methods and the
   * optional `subscribed`, `unsubscribed` and `dispose` hooks. Pass the stream's definition to get
   * its event options (sticky, binary, lossy) and to accept only its methods and events
   */
  handleStream(name, handler, definition) {
    assertContractName(name);
    const entry = {
      handler,
      definition
    };
    this._streamHandlers.set(name, entry);
    return new import_disposiq2.DisposableAction(() => {
      if (this._streamHandlers.get(name) === entry) {
        this._streamHandlers.delete(name);
      }
    });
  }
  expose(first, second) {
    const store = new import_disposiq2.DisposableStore();
    if (second === void 0) {
      const implementation2 = first;
      for (const name of exposedMethodNames(implementation2)) {
        const fn = implementation2[name];
        store.add(
          this.handle(
            name,
            (params, context) => fn.call(implementation2, params, context)
          )
        );
      }
      return store;
    }
    const contract2 = first;
    const implementation = second;
    const functionOf = (name) => {
      const fn = implementation[name];
      if (typeof fn !== "function") {
        throw new TypeError(`The implementation has no function "${name}"`);
      }
      return fn;
    };
    for (const name of Object.keys(contract2.requests)) {
      const fn = functionOf(name);
      store.add(
        this.handle(
          name,
          (params, context) => fn.call(implementation, params, context)
        )
      );
    }
    for (const name of Object.keys(contract2.notifications)) {
      const fn = functionOf(name);
      const context = {
        peer: this,
        method: name,
        signal: this._abort.signal
      };
      store.add(
        this.onNotification(name, (params) => {
          const result = fn.call(implementation, params, context);
          if (isPromise(result)) {
            result.catch(
              (e) => this._logError("Notification handler failed", e)
            );
          }
        })
      );
    }
    for (const name of Object.keys(contract2.streams)) {
      const fn = functionOf(name);
      store.add(
        this.handleStream(
          name,
          (params, stream2, context) => fn.call(implementation, params, stream2, context),
          contract2.streams[name]
        )
      );
    }
    return store;
  }
  client(contract2) {
    if (contract2 === void 0) {
      const functions = /* @__PURE__ */ new Map();
      return new Proxy(
        {},
        {
          get: (_target, property) => {
            if (isDeniedProperty(property)) {
              return void 0;
            }
            const method2 = property;
            let fn = functions.get(method2);
            if (fn === void 0) {
              fn = (params, options) => this.request(method2, params, options);
              functions.set(method2, fn);
            }
            return fn;
          },
          set: () => false
        }
      );
    }
    const client = {};
    for (const name of Object.keys(contract2.requests)) {
      client[name] = (params, options) => this.request(name, params, options);
    }
    for (const name of Object.keys(contract2.notifications)) {
      client[name] = (params) => this.notify(name, params);
    }
    for (const name of Object.keys(contract2.streams)) {
      const definition = contract2.streams[name];
      client[name] = (params, options) => this._openStream(name, params, options, definition);
    }
    return Object.freeze(client);
  }
  /**
   * Alias of {@link request}
   */
  sendRequest(method2, params) {
    return this.request(method2, params);
  }
  /**
   * Alias of {@link notify}
   */
  sendNotification(method2, params) {
    return this.notify(method2, params);
  }
  /**
   * Sends an error, answering the request `id` or, without one, as a general error
   */
  sendError(error, id) {
    try {
      this._assertOpen();
      return Promise.resolve(
        thenValue(this._codec.encode(error.data), (data) => {
          this._rpc.sendError(withData(error, data), id);
        })
      );
    } catch (e) {
      return Promise.reject(e);
    }
  }
  /**
   * Alias of {@link handle}: the handler gets the params only
   */
  setRequestHandler(method2, listener) {
    return this.handle(method2, (params) => listener(params));
  }
  /**
   * Closes the channel. The peer closes when the channel reports it
   */
  close(code, reason) {
    const close = this._text.close;
    return close?.call(this._text, code, reason);
  }
  /**
   * Closes the peer without waiting for the channel: every stream closes with code 1006, pending
   * requests reject with `ConnectionClosedException`
   */
  dispose() {
    this._handleClose();
    this._rpc.dispose();
    this._disposables.dispose();
  }
  /** @internal */
  _logError(message, error) {
    this._logger.error(message, error);
  }
  /** @internal */
  _isCongested() {
    const amounts = [this._binary?.bufferedAmount, this._text.bufferedAmount];
    for (const amount of amounts) {
      if (typeof amount === "number" && amount > this._lossyThreshold) {
        return true;
      }
    }
    return false;
  }
  /**
   * Sends a notification and only logs a failure
   *
   * @internal
   */
  _notifyQuietly(method2, params) {
    if (this._closed) {
      return;
    }
    try {
      this._rpc.sendNotification(method2, params);
    } catch (e) {
      this._logError(`Sending ${method2} failed`, e);
    }
  }
  /** @internal */
  _dropNotification(method2) {
    const entry = this._notifications.get(method2);
    if (entry === void 0 || entry.dispatcher.hasSubscriptions) {
      return;
    }
    entry.subscription.dispose();
    this._notifications.delete(method2);
  }
  /**
   * Sends a jrx protocol request whose params and result are envelopes: the values inside them
   * pass through the type mappers at any depth
   *
   * @internal
   */
  _streamRequest(method2, envelope, options) {
    try {
      this._assertOpen();
      return Promise.resolve(
        thenValue(
          this._codec.encode(envelope),
          (encoded) => raceAbort(
            this._rpc.sendRequest(method2, encoded, options),
            options?.signal
          ).then(
            (raw) => typeof raw !== "object" || raw === null ? {} : this._codec.decode(raw),
            (e) => thenValue(this._remoteError(e), (error) => Promise.reject(error))
          )
        )
      );
    } catch (e) {
      return Promise.reject(e);
    }
  }
  /** @internal */
  _streamCall(stream2, method2, params, options) {
    const call = this._call(
      "outgoing",
      "stream.method",
      method2,
      params,
      options?.signal,
      {
        id: stream2.id,
        name: stream2.name
      }
    );
    return this._runOutgoing(
      call,
      () => this._streamRequest(
        Methods.streamMethod,
        { id: stream2.id, method: call.method, params: call.params },
        { signal: call.signal, timeout: options?.timeout }
      ).then((envelope) => envelope.result)
    );
  }
  /** @internal */
  _streamFinished(stream2) {
    if (this._opened.get(stream2.id) === stream2) {
      this._opened.delete(stream2.id);
    }
  }
  /** @internal */
  _streamAcceptedClosed(stream2) {
    if (this._accepted.get(stream2.id) === stream2) {
      this._accepted.delete(stream2.id);
    }
  }
  /**
   * Sends one stream event: bytes as a binary `$stream.event` frame, anything else as a
   * `$stream.event` notification. `sent` is told the event's cost (its bytes, or `creditSize`)
   * once it is on its way, in the order events go out
   *
   * @internal
   */
  _sendStreamEvent(id, event2, value, sent) {
    this._assertOpen();
    if (isBinary(value)) {
      const data = toBytes(value);
      const header = encodeStreamEventHeader(id, 0, event2);
      const result = this._sendFrame(Methods.streamEvent, [header, data]);
      sent(data.length);
      return result;
    }
    return thenValue(
      this._codec.encode({ id, event: event2, data: value }),
      (encoded) => {
        this._assertOpen();
        this._rpc.sendNotification(Methods.streamEvent, encoded);
        sent(creditSize(value));
      }
    );
  }
  _assertOpen() {
    if (this._closed) {
      throw new rpc.ConnectionClosedException();
    }
  }
  _call(direction, kind, method2, params, signal, stream2) {
    return { direction, kind, method: method2, params, peer: this, signal, stream: stream2 };
  }
  _runOutgoing(call, final) {
    return runMiddleware(this._outgoing.slice(), call, final);
  }
  _runIncoming(call, final) {
    return runMiddleware(this._incoming.slice(), call, final);
  }
  _sendRequest(method2, params, signal, timeout) {
    try {
      signal?.throwIfAborted();
      this._assertOpen();
      return Promise.resolve(
        thenValue(this._encodeRoot(params), (encoded) => {
          signal?.throwIfAborted();
          return raceAbort(
            this._rpc.sendRequest(method2, encoded, { signal, timeout }),
            signal
          ).then(
            (raw) => this._decodeRoot(raw),
            (e) => thenValue(this._remoteError(e), (error) => Promise.reject(error))
          );
        })
      );
    } catch (e) {
      return Promise.reject(e);
    }
  }
  _sendNotification(method2, params) {
    try {
      this._assertOpen();
      if (isBinary(params) || typeof Blob !== "undefined" && params instanceof Blob) {
        return this.sendBinary(method2, params);
      }
      return Promise.resolve(
        thenValue(this._codec.encode(params), (encoded) => {
          this._rpc.sendNotification(method2, encoded);
        })
      );
    } catch (e) {
      return Promise.reject(e);
    }
  }
  _sendFrame(method2, parts) {
    if (this._binary === void 0) {
      throw new Error("This peer has no binary channel");
    }
    this._assertOpen();
    return this._binary.send(encodeBinaryFrame(method2, ...parts));
  }
  _encodeRoot(value) {
    if (isBinary(value)) {
      return {
        __jsrType: "binary",
        __jsrData: this._references.serialize(value)
      };
    }
    return this._codec.encode(value);
  }
  _decodeRoot(value) {
    if (isTypedValue(value) && value.__jsrType === "binary") {
      return this._references.deserialize(value.__jsrData);
    }
    return this._codec.decode(value);
  }
  _encodeResult(result) {
    if (result === void 0) {
      return null;
    }
    return this._encodeRoot(result);
  }
  /**
   * An error the other side answered with, as an `RpcException` with its data decoded
   */
  _remoteError(error) {
    if (!(error instanceof rpc.RpcException) && (error instanceof Error || !rpc.isRpcError(error))) {
      return error;
    }
    const toException = (data) => new rpc.RpcException(withData(error, data));
    try {
      const data = this._codec.decode(error.data);
      return isPromise(data) ? data.then(toException, () => toException(error.data)) : toException(data);
    } catch {
      return toException(error.data);
    }
  }
  /**
   * The error a failed handler answers with: an RPC error as it is (data encoded), anything else as
   * `-32000` with the error's message
   */
  _toRpcError(error) {
    if (rpc.isRpcError(error)) {
      if (error.data === void 0) {
        return Promise.resolve(new rpc.RpcException(withData(error, void 0)));
      }
      return Promise.resolve(this._codec.encode(error.data)).then(
        (data) => new rpc.RpcException(withData(error, data)),
        () => new rpc.RpcException(withData(error, void 0))
      );
    }
    const message = error instanceof Error ? error.message : error === void 0 ? "" : String(error);
    return Promise.resolve(
      new rpc.RpcException({
        code: rpc.SERVER_ERROR,
        message: message || rpc.Errors.serverError.message
      })
    );
  }
  /**
   * Decodes incoming data and delivers it in the order the messages arrived, even when a type
   * mapper decodes asynchronously
   */
  _receive(decode, deliver, fail) {
    const onError = (e) => {
      if (fail !== void 0) {
        fail(e);
      } else {
        this._logError("Failed to decode a message", e);
      }
    };
    const run = () => {
      let decoded;
      try {
        decoded = decode();
      } catch (e) {
        onError(e);
        return void 0;
      }
      if (!isPromise(decoded)) {
        this._safely(() => deliver(decoded));
        return void 0;
      }
      return decoded.then(
        (value) => this._safely(() => deliver(value)),
        onError
      );
    };
    const tail = this._inboxTail;
    if (tail === void 0) {
      const pending = run();
      if (pending !== void 0) {
        this._setInboxTail(pending);
      }
      return;
    }
    this._setInboxTail(tail.then(run));
  }
  _setInboxTail(tail) {
    this._inboxTail = tail;
    tail.then(() => {
      if (this._inboxTail === tail) {
        this._inboxTail = void 0;
      }
    });
  }
  _safely(action) {
    try {
      action();
    } catch (e) {
      this._logError("A message handler failed", e);
    }
  }
  _listen(method2, handler) {
    this._disposables.add(
      this._rpc.onNotification(method2).subscribe(
        (raw) => this._receive(
          () => this._codec.decode(raw),
          (envelope) => {
            if (typeof envelope === "object" && envelope !== null) {
              handler(envelope);
            }
          }
        )
      )
    );
  }
  _serveRequest(method2, raw, handler, signal) {
    return new Promise((resolve, reject) => {
      this._receive(
        () => this._decodeRoot(raw),
        (params) => {
          const call = this._call("incoming", "request", method2, params, signal);
          const context = {
            peer: this,
            method: method2,
            signal
          };
          this._runIncoming(call, () => handler(call.params, context)).then((result) => this._encodeResult(result)).then(resolve, (e) => this._toRpcError(e).then(reject));
        },
        () => reject(new rpc.RpcException(rpc.Errors.invalidParams))
      );
    });
  }
  /**
   * Serves a jrx protocol request: decodes the envelope, runs `serve` and encodes its envelope
   */
  _serve(raw, serve) {
    return new Promise((resolve, reject) => {
      this._receive(
        () => this._codec.decode(raw),
        (envelope) => {
          if (typeof envelope !== "object" || envelope === null) {
            reject(new rpc.RpcException(rpc.Errors.invalidParams));
            return;
          }
          let served;
          try {
            served = serve(envelope);
          } catch (e) {
            this._toRpcError(e).then(reject);
            return;
          }
          Promise.resolve(served).then((result) => this._codec.encode(result)).then(resolve, (e) => this._toRpcError(e).then(reject));
        },
        () => reject(new rpc.RpcException(rpc.Errors.invalidParams))
      );
    });
  }
  _acceptStream(envelope) {
    const { id, name, params, window } = envelope;
    if (typeof id !== "number" || !Number.isInteger(id) || id <= 0 || id > 4294967295 || typeof name !== "string") {
      throw new rpc.RpcException(rpc.Errors.invalidParams);
    }
    if (this._accepted.has(id)) {
      throw new rpc.RpcException({
        ...rpc.Errors.invalidRequest,
        data: { details: `Stream ${id} is already open` }
      });
    }
    const entry = this._streamHandlers.get(name);
    if (entry === void 0) {
      throw new rpc.RpcException(rpc.Errors.methodNotFound);
    }
    const stream2 = new ServerStream(
      this,
      id,
      name,
      typeof window === "number" && window > 0 ? window : 0,
      entry.definition
    );
    this._accepted.set(id, stream2);
    const call = this._call(
      "incoming",
      "stream.open",
      name,
      params,
      stream2.signal,
      {
        id,
        name
      }
    );
    return this._runIncoming(
      call,
      () => entry.handler(call.params, stream2.context, stream2.callContext(name))
    ).then(
      (implementation) => {
        if (typeof implementation !== "object" || implementation === null || !stream2.attach(implementation)) {
          stream2.close(CloseCodes.error, void 0, false);
          throw new rpc.RpcException({
            code: ErrorCodes.streamClosed,
            message: "Stream closed while opening"
          });
        }
        return {};
      },
      (e) => {
        stream2.close(CloseCodes.error, void 0, false);
        throw e;
      }
    );
  }
  _serveStreamMethod(envelope) {
    const { id, method: method2, params } = envelope;
    const stream2 = this._accepted.get(id);
    if (stream2 === void 0 || !stream2.isOpen) {
      throw new rpc.RpcException({
        code: ErrorCodes.streamClosed,
        message: "Stream closed"
      });
    }
    const fn = typeof method2 === "string" ? stream2.method(method2) : void 0;
    if (fn === void 0) {
      throw new rpc.RpcException(rpc.Errors.methodNotFound);
    }
    const call = this._call(
      "incoming",
      "stream.method",
      method2,
      params,
      stream2.signal,
      { id: stream2.id, name: stream2.name }
    );
    return this._runIncoming(
      call,
      () => fn(call.params, stream2.callContext(method2))
    ).then((result) => ({ result }));
  }
  _openStream(name, params, options, definition) {
    const signal = options?.signal;
    if (signal?.aborted) {
      return Promise.reject(abortReason(signal));
    }
    if (this._closed) {
      return Promise.reject(new rpc.ConnectionClosedException());
    }
    this._streamIds = this._streamIds >= 4294967295 ? 1 : this._streamIds + 1;
    const id = this._streamIds;
    const stream2 = new ClientStream(this, id, name, this._streamWindow);
    this._opened.set(id, stream2);
    const call = this._call("outgoing", "stream.open", name, params, signal, {
      id,
      name
    });
    const opening = this._runOutgoing(
      call,
      () => this._streamRequest(
        Methods.streamOpen,
        {
          id,
          name,
          params: call.params,
          window: this._streamWindow
        },
        { signal: call.signal, timeout: options?.timeout }
      )
    );
    const abort = () => {
      if (stream2.state.value !== "opening") {
        return;
      }
      stream2._abandon();
      this._streamRequest(Methods.streamClose, {
        id,
        code: CloseCodes.normal,
        reason: "aborted"
      }).catch(noop);
    };
    return raceAbort(opening, signal, abort).then(
      () => {
        if (stream2.state.value !== "opening") {
          throw new StreamClosedError(CloseCodes.abnormal, "connection closed");
        }
        stream2._open(signal);
        return definition === void 0 ? createDynamicHandle(stream2) : createDefinedHandle(stream2, definition);
      },
      (e) => {
        if (e instanceof rpc.RequestTimeoutException) {
          abort();
        } else {
          stream2._abandon();
        }
        throw e;
      }
    );
  }
  _receiveFrame(frame) {
    let decoded;
    try {
      decoded = decodeBinaryFrame(frame);
    } catch (e) {
      this._logError("Failed to read a binary frame", e);
      return;
    }
    if (decoded === void 0) {
      this._logger.warn("Dropped a binary frame without a method name");
      return;
    }
    const { method: method2, payload } = decoded;
    if (method2 === Methods.binary) {
      const reference = decodeBinaryReferencePayload(payload);
      if (reference !== void 0) {
        this._references.receive(reference.reference, reference.data);
      }
      return;
    }
    if (method2 === Methods.streamEvent) {
      this._receive(
        () => decodeStreamEventPayload(payload),
        (event2) => {
          if (event2 === void 0) {
            this._logger.warn("Dropped a malformed binary stream event");
            return;
          }
          this._opened.get(event2.streamId)?._receiveEvent(event2.event, event2.data);
        }
      );
      return;
    }
    this._receive(
      () => payload,
      (data) => this._deliverNotification(method2, data)
    );
  }
  _deliverNotification(method2, params) {
    const entry = this._notifications.get(method2);
    if (entry === void 0) {
      this._logger.debug("Unhandled notification", method2);
      return;
    }
    const dispatch = (value) => entry.dispatcher.dispatch(
      value,
      (e) => this._logError(`Listener for "${method2}" failed`, e)
    );
    if (this._incoming.length === 0) {
      dispatch(params);
      return;
    }
    const call = this._call(
      "incoming",
      "notification",
      method2,
      params,
      this._abort.signal
    );
    this._runIncoming(call, () => dispatch(call.params)).catch(
      (e) => this._logError(`Notification "${method2}" failed`, e)
    );
  }
  _receiveGeneralError(error) {
    this._receive(
      () => this._codec.decode(error.data),
      (data) => this._onGeneralError.dispatch(
        withData(error, data),
        (e) => this._logError("General error listener failed", e)
      )
    );
  }
  _handleClose() {
    if (this._closed) {
      return;
    }
    this._closed = true;
    this._state.value = "closed";
    this._abort.abort();
    for (const stream2 of Array.from(this._opened.values())) {
      stream2._finish(CloseCodes.abnormal, "connection closed");
    }
    for (const stream2 of Array.from(this._accepted.values())) {
      stream2.close(CloseCodes.abnormal, "connection closed", false);
    }
    this._callbacks.releaseAll();
    this._references.clear(new rpc.ConnectionClosedException());
    this._onClose.dispatch(
      this._closeEvent ?? {},
      (e) => this._logError("Close listener failed", e)
    );
  }
};
function initPeer(channels, id, logger) {
  return Peer2.fromChannels(channels, { id, logger });
}
function addTo(list, middleware) {
  list.push(middleware);
  return new import_disposiq2.DisposableAction(() => {
    const index = list.indexOf(middleware);
    if (index !== -1) {
      list.splice(index, 1);
    }
  });
}
function withData(error, data) {
  if (data === void 0) {
    return { code: error.code, message: error.message };
  }
  return { code: error.code, message: error.message, data };
}
function exposedMethodNames(target) {
  const prototype = Object.getPrototypeOf(target);
  const source = prototype === null || prototype === Object.prototype ? target : prototype;
  const names = [];
  for (const name of Object.getOwnPropertyNames(source)) {
    if (name === "constructor" || name.startsWith("_") || name.startsWith("#")) {
      continue;
    }
    const descriptor = Object.getOwnPropertyDescriptor(source, name);
    if (descriptor === void 0 || descriptor.get !== void 0 || descriptor.set !== void 0 || typeof descriptor.value !== "function") {
      continue;
    }
    names.push(name);
  }
  return names;
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  BufferMapper,
  CallbackMapper,
  CloseCodes,
  Codec,
  DateMapper,
  ErrorCodes,
  Methods,
  Peer,
  StreamClosedError,
  callbackMethodPrefix,
  contract,
  dataChannelChannel,
  decodeBinaryFrame,
  encodeBinaryFrame,
  event,
  initPeer,
  isBinary,
  isTypedValue,
  method,
  notification,
  request,
  reservedStreamMembers,
  reservedTypeNames,
  splitDuplexChannel,
  stream,
  streamImplementationHooks,
  type,
  webSocketChannel
});
