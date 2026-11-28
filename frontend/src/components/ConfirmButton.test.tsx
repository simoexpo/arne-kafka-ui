import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, fireEvent, render, screen } from '@testing-library/react'
import { ConfirmButton } from './ConfirmButton'

// A destructive action takes two deliberate clicks: the first arms the
// button and changes its label, the second applies — but only after a
// short guard, so a double-click arms and is then swallowed.
describe('ConfirmButton', () => {
  beforeEach(() => vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] }))
  afterEach(() => vi.useRealTimers())
  const mount = (onConfirm = vi.fn(), disabled = false) => {
    render(<ConfirmButton label="Reset offsets" confirmLabel="Confirm: reset 2 partitions" disabled={disabled} onConfirm={onConfirm} />)
    return onConfirm
  }

  it('the first click arms and relabels, and a double-click never applies', () => {
    const onConfirm = mount()
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    fireEvent.click(screen.getByRole('button', { name: 'Confirm: reset 2 partitions' }))
    expect(screen.getByRole('button', { name: 'Confirm: reset 2 partitions' })).toHaveAttribute('data-armed', 'true')
    expect(onConfirm).not.toHaveBeenCalled()
  })

  it('a second click after the guard applies, once', () => {
    const onConfirm = mount()
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    vi.advanceTimersByTime(700)
    fireEvent.click(screen.getByRole('button', { name: 'Confirm: reset 2 partitions' }))
    expect(onConfirm).toHaveBeenCalledTimes(1)
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toHaveAttribute('data-armed', 'false')
  })

  it('disarms when the pointer leaves, on Escape, or after a few seconds', () => {
    const onConfirm = mount()
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    fireEvent.mouseLeave(screen.getByRole('button'))
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    fireEvent.keyDown(screen.getByRole('button'), { key: 'Escape' })
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    act(() => { vi.advanceTimersByTime(5_500) })
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeInTheDocument()
    expect(onConfirm).not.toHaveBeenCalled()
  })

  it('never arms while disabled', () => {
    mount(vi.fn(), true)
    fireEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeDisabled()
  })
})
