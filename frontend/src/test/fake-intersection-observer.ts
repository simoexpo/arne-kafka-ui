import { act } from '@testing-library/react'

type IsOnScreen = (element: Element) => boolean

const everythingOnScreen: IsOnScreen = () => true
let isOnScreen = everythingOnScreen
const observers = new Set<FakeIntersectionObserver>()

export class FakeIntersectionObserver {
  private lastReported = new Map<Element, boolean | undefined>()
  private readonly callback: IntersectionObserverCallback

  constructor(callback: IntersectionObserverCallback) {
    this.callback = callback
    observers.add(this)
  }
  observe(element: Element) {
    this.lastReported.set(element, undefined)
    queueMicrotask(() => act(() => this.reportChanges()))
  }
  unobserve(element: Element) {
    this.lastReported.delete(element)
  }
  disconnect() {
    this.lastReported.clear()
    observers.delete(this)
  }
  takeRecords(): IntersectionObserverEntry[] {
    return []
  }
  reportChanges() {
    for (const [element, last] of this.lastReported) {
      const now = isOnScreen(element)
      if (now === last) continue
      this.lastReported.set(element, now)
      this.callback(
        [{ target: element, isIntersecting: now } as IntersectionObserverEntry],
        this as unknown as IntersectionObserver,
      )
    }
  }
}

export function putOnScreen(next: IsOnScreen) {
  isOnScreen = next
  act(() => observers.forEach((observer) => observer.reportChanges()))
}

export function liveObserverCount(): number {
  return observers.size
}

export function resetOnScreen() {
  isOnScreen = everythingOnScreen
}
