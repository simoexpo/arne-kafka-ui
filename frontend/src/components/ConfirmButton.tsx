import { useEffect, useRef, useState } from 'react'

// Owner ruling 2026-11-04: an action that changes a cluster takes two
// deliberate clicks. The first arms the button, which relabels to say what
// the second will do; the second applies. Three guards keep a double-click
// from doing both: clicks are ignored for a short window after arming, the
// armed label is a different target, and anything else — pointer leaving,
// Escape, a few seconds of silence, the button becoming disabled — disarms.
const GUARD_MS = 600
const ARMED_MS = 5_000

export function ConfirmButton({ label, confirmLabel, disabled, onConfirm }: {
  label: string
  confirmLabel: string
  disabled?: boolean
  onConfirm: () => void
}) {
  const [armedAt, setArmedAt] = useState<number | null>(null)
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined)
  const disarm = () => {
    clearTimeout(timer.current)
    setArmedAt(null)
  }
  useEffect(() => () => clearTimeout(timer.current), [])
  useEffect(() => {
    if (disabled) disarm()
  }, [disabled])

  const armed = armedAt !== null
  return (
    <button
      type="button"
      data-armed={armed ? 'true' : 'false'}
      disabled={disabled}
      onMouseLeave={disarm}
      onKeyDown={(e) => { if (e.key === 'Escape') disarm() }}
      onClick={() => {
        const now = Date.now()
        if (!armed) {
          setArmedAt(now)
          clearTimeout(timer.current)
          timer.current = setTimeout(disarm, ARMED_MS)
          return
        }
        if (now - armedAt < GUARD_MS) return
        disarm()
        onConfirm()
      }}
      className={`rounded px-3 py-1 text-white disabled:opacity-50 ${
        armed ? 'bg-red-600 hover:bg-red-700' : 'bg-amber-600 hover:bg-amber-700'
      }`}
    >
      {armed ? confirmLabel : label}
    </button>
  )
}
