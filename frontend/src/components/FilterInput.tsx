import { useEffect, useId, useRef, useState } from 'react'
import type { KeyboardEvent } from 'react'

const NO_ROW = -1

export function FilterInput({
  value,
  onChange,
  placeholder,
  ariaLabel,
  className = 'w-72',
  fullWidth = false,
  proposals,
  optionalProposals,
  onOpenChange,
}: {
  value: string
  onChange: (value: string) => void
  placeholder: string
  ariaLabel?: string
  className?: string
  fullWidth?: boolean
  // Autocomplete rows for the current text. Without
  // this prop the input has no combobox semantics at all — the other filter
  // boxes (topics, groups) stay plain inputs.
  proposals?: (text: string) => readonly string[]
  // True when the text is a search in its own right: the rows are only on
  // offer, so none is selected until the reader picks one.
  optionalProposals?: (text: string) => boolean
  // Fires when the dropdown opens/closes. The parent decides what an open
  // dropdown means for the text being typed.
  onOpenChange?: (open: boolean) => void
}) {
  const inputRef = useRef<HTMLInputElement>(null)
  const listId = useId()
  const [focused, setFocused] = useState(false)
  const [dismissed, setDismissed] = useState(false)
  const [pickedRow, setPickedRow] = useState<number | null>(null)

  const rows = proposals && focused && !dismissed ? proposals(value) : []
  const open = rows.length > 0
  const firstRow = optionalProposals?.(value) ? NO_ROW : 0
  const highlightClamped = Math.min(pickedRow ?? firstRow, rows.length - 1)

  useEffect(() => {
    onOpenChange?.(open)
  }, [open, onOpenChange])

  // Keyboard navigation past the visible window scrolls the highlighted
  // option into view (guarded: jsdom has no scrollIntoView).
  useEffect(() => {
    if (!open) return
    document.getElementById(`${listId}-${highlightClamped}`)?.scrollIntoView?.({ block: 'nearest' })
  }, [open, listId, highlightClamped])

  const accept = (row: string) => {
    onChange(row)
    setPickedRow(null)
    inputRef.current?.focus()
  }

  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (!open) return
    // Step from the CLAMPED position: rows can shrink under a stale raw
    // highlight (field set changed while open), and stepping from the raw
    // value would jump arbitrarily instead of moving one visible row.
    if (e.key === 'ArrowDown') {
      e.preventDefault()
      setPickedRow((highlightClamped + 1) % rows.length)
    } else if (e.key === 'ArrowUp') {
      e.preventDefault()
      setPickedRow(highlightClamped <= 0 ? rows.length - 1 : highlightClamped - 1)
    } else if (e.key === 'Enter' || e.key === 'Tab') {
      if (highlightClamped === NO_ROW) {
        if (e.key === 'Enter') setDismissed(true)
        return
      }
      e.preventDefault()
      accept(rows[highlightClamped])
    } else if (e.key === 'Escape') {
      setDismissed(true)
    }
  }

  return (
    <div className={`relative ${fullWidth ? 'block w-full' : 'inline-block w-fit'}`}>
      <input
        ref={inputRef}
        value={value}
        onChange={(e) => {
          setDismissed(false)
          setPickedRow(null)
          onChange(e.target.value)
        }}
        onFocus={() => setFocused(true)}
        onBlur={() => setFocused(false)}
        onKeyDown={onKeyDown}
        placeholder={placeholder}
        aria-label={ariaLabel}
        {...(proposals
          ? {
              role: 'combobox',
              'aria-expanded': open,
              'aria-controls': open ? listId : undefined,
              'aria-activedescendant': open && highlightClamped !== NO_ROW ? `${listId}-${highlightClamped}` : undefined,
            }
          : {})}
        className={`${className} rounded border border-zinc-300 bg-transparent px-3 py-1.5 pr-7 text-sm outline-none focus:border-zinc-500 dark:border-zinc-700`}
      />
      {value !== '' && (
        <button
          type="button"
          aria-label="clear filter"
          onClick={() => {
            onChange('')
            inputRef.current?.focus()
          }}
          className="absolute right-1.5 top-1/2 -translate-y-1/2 text-zinc-400 hover:text-zinc-700 dark:text-zinc-500 dark:hover:text-zinc-300"
        >
          ×
        </button>
      )}
      {open && (
        <ul
          id={listId}
          role="listbox"
          // Visual cap only — every match stays in the list and scrolls
          // into reach; a data cap silently dropped rows (owner ruling
          // 2026-08-18).
          className="absolute left-0 top-full z-10 mt-1 max-h-56 w-full overflow-y-auto rounded border border-zinc-300 bg-white py-1 text-sm shadow-lg dark:border-zinc-700 dark:bg-zinc-950"
        >
          {rows.map((row, i) => (
            <li
              key={row}
              id={`${listId}-${i}`}
              role="option"
              aria-selected={i === highlightClamped}
              data-testid="filter-proposal"
              // mousedown would blur the input and close the list before the
              // click lands — swallow it so the click's accept() wins.
              onMouseDown={(e) => e.preventDefault()}
              onClick={() => accept(row)}
              className={`cursor-pointer px-3 py-1 font-mono ${i === highlightClamped ? 'bg-zinc-100 dark:bg-zinc-800' : ''}`}
            >
              {row}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
