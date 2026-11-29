import { describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Switch } from './Switch'

// Same dedup shape as the Stat.tsx precedent: TopicsPage's "show internal"
// switch and TopicDetailPage's "show all configs" switch used to each
// define byte-identical Tailwind track/thumb markup — nothing enforced
// they'd keep agreeing. This is a consistency guarantee only; no visual
// change is intended for either call site.
describe('Switch', () => {
  it('keeps its thumb white in both themes, never the colour of the page', () => {
    render(<Switch label="show internal" checked={false} onChange={() => {}} />)

    const thumb = screen.getByTestId('switch-thumb')

    expect(thumb.className).toMatch(/\bbg-white\b/)
    expect(thumb.className).not.toMatch(/\bdark:|\bbg-page\b/)
  })

  it('renders the visible label text', () => {
    render(<Switch checked={false} label="show internal" onChange={vi.fn()} />)
    expect(screen.getByText('show internal')).toBeInTheDocument()
  })

  it('reflects checked via role=switch and aria-checked', () => {
    render(<Switch checked label="show internal" onChange={vi.fn()} />)
    expect(screen.getByRole('switch', { name: 'show internal' })).toHaveAttribute('aria-checked', 'true')
  })

  it('unchecked reflects aria-checked=false', () => {
    render(<Switch checked={false} label="show internal" onChange={vi.fn()} />)
    expect(screen.getByRole('switch', { name: 'show internal' })).toHaveAttribute('aria-checked', 'false')
  })

  it('calls onChange when clicked', async () => {
    const onChange = vi.fn()
    render(<Switch checked={false} label="show internal" onChange={onChange} />)
    await userEvent.click(screen.getByRole('switch', { name: 'show internal' }))
    expect(onChange).toHaveBeenCalledTimes(1)
  })

  it('explains itself through a question mark that is not part of the clickable label', async () => {
    const onChange = vi.fn()
    render(<Switch checked={false} label="show internal" hint="hidden: internal topics" onChange={onChange} />)
    const hint = screen.getByTestId('hint')
    expect(hint).toHaveAttribute('title', 'hidden: internal topics')
    expect(hint.closest('label')).toBeNull()
    await userEvent.click(hint)
    expect(onChange).not.toHaveBeenCalled()
  })

  it('shows no question mark when there is nothing to explain', () => {
    render(<Switch checked={false} label="show all configs" onChange={vi.fn()} />)
    expect(screen.queryByTestId('hint')).not.toBeInTheDocument()
  })

  it('supports a separate accessible name via ariaLabel', () => {
    render(<Switch checked={false} label="show all configs" ariaLabel="show all configs" onChange={vi.fn()} />)
    expect(screen.getByRole('switch', { name: 'show all configs' })).toBeInTheDocument()
  })
})
