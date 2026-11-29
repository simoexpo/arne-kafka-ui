import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, render, screen } from '@testing-library/react'
import { PublishedNotice } from './PublishedNotice'

describe('PublishedNotice', () => {
  beforeEach(() => vi.useFakeTimers())
  afterEach(() => vi.useRealTimers())

  it('says where a single message landed', () => {
    render(<PublishedNotice published={[{ partition: 2, offset: 7, error: null }]} onExpire={() => {}} />)
    expect(screen.getByRole('status')).toHaveTextContent('published 1 message at p2·7')
  })

  it('counts a batch instead of listing every landing', () => {
    const published = [{ partition: 0, offset: 1, error: null }, { partition: 1, offset: 4, error: null }]
    render(<PublishedNotice published={published} onExpire={() => {}} />)
    expect(screen.getByRole('status')).toHaveTextContent('published 2 messages')
    expect(screen.getByRole('status')).not.toHaveTextContent('p0')
  })

  it('expires on its own after a few seconds, not before', () => {
    const onExpire = vi.fn()
    render(<PublishedNotice published={[{ partition: 2, offset: 7, error: null }]} onExpire={onExpire} />)
    act(() => { vi.advanceTimersByTime(5_900) })
    expect(onExpire).not.toHaveBeenCalled()
    act(() => { vi.advanceTimersByTime(200) })
    expect(onExpire).toHaveBeenCalledTimes(1)
  })
})
