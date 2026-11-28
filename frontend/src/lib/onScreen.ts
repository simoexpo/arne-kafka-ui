import { useCallback, useState, type RefCallback } from 'react'

export function useOnScreen(): [observe: RefCallback<Element>, onScreen: boolean] {
  const [onScreen, setOnScreen] = useState(false)
  const observe = useCallback<RefCallback<Element>>((element) => {
    // The type allows null, but React never passes it to a ref callback that
    // returns a cleanup: detaching runs the cleanup below instead.
    if (!element) return
    const observer = new IntersectionObserver((entries) => {
      const latest = entries.at(-1)
      if (latest) setOnScreen(latest.isIntersecting)
    })
    observer.observe(element)
    return () => {
      observer.disconnect()
      setOnScreen(false)
    }
  }, [])
  return [observe, onScreen]
}
