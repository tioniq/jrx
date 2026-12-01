import { DisposableAction, type Disposiq } from "@tioniq/disposiq"
import { EventObserver, EventSafeDispatcher } from "@tioniq/eventiq"

/**
 * An event that calls `onFirst` when it gets its first subscriber and `onLast` when the last one
 * leaves. A listener that throws is reported to `onError` and does not stop the others
 */
export class LazyEvent<T> extends EventObserver<T> {
  private _dispatcher = new EventSafeDispatcher<T>()
  private _count = 0
  private _generation = 0
  private readonly _onFirst: () => void
  private readonly _onLast: () => void
  private readonly _onError: (error: unknown) => void

  constructor(
    onFirst: () => void,
    onLast: () => void,
    onError: (error: unknown) => void,
  ) {
    super()
    this._onFirst = onFirst
    this._onLast = onLast
    this._onError = onError
  }

  get hasSubscribers(): boolean {
    return this._count > 0
  }

  subscribe(callback: (value: T) => void): Disposiq {
    const generation = this._generation
    const subscription = this._dispatcher.subscribe((value) => callback(value))
    this._count++
    if (this._count === 1) {
      this._onFirst()
    }
    return new DisposableAction(() => {
      subscription.dispose()
      if (generation !== this._generation) {
        return
      }
      this._count--
      if (this._count === 0) {
        this._onLast()
      }
    })
  }

  dispatch(value: T): void {
    this._dispatcher.dispatch(value, this._onError)
  }

  /**
   * Drops every subscription without calling `onLast`
   */
  release(): void {
    this._generation++
    this._count = 0
    this._dispatcher = new EventSafeDispatcher<T>()
  }
}
