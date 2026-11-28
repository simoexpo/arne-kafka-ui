import type { ReactNode } from 'react'

// Every modal's first row: its title and, in the corner, the one way to
// dismiss it by mouse. Escape and clicking outside stay with the dialog.
export function DialogTitle({ children, onClose }: { children: ReactNode; onClose: () => void }) {
  return (
    <div className="flex items-start gap-3">
      <h2 className="font-semibold">{children}</h2>
      <button
        type="button"
        aria-label="close"
        onClick={onClose}
        className="-mr-1.5 -mt-1.5 ml-auto flex h-7 w-7 items-center justify-center rounded text-lg text-zinc-400 hover:bg-zinc-100 hover:text-zinc-700 dark:text-zinc-500 dark:hover:bg-zinc-800 dark:hover:text-zinc-300"
      >
        ×
      </button>
    </div>
  )
}
