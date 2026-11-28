import { describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import { FilterBar } from './FilterBar'

const base = {
  value: '',
  onChange: vi.fn(),
  proposals: () => [],
  onProposalsOpenChange: vi.fn(),
  onCancel: vi.fn(),
}

describe('FilterBar', () => {
  it('says a page is loading while one is in flight and no scan progress owns the space', () => {
    render(<FilterBar {...base} progress={null} loading />)
    expect(screen.getByTestId('page-loading')).toHaveTextContent(/loading messages…/)
  })

  it('scan progress replaces the plain loading state — never both', () => {
    render(<FilterBar {...base} progress={{ scanned: 4200, matches: 3, budget: 250000 }} loading />)
    expect(screen.getByTestId('filter-progress')).toBeInTheDocument()
    expect(screen.queryByTestId('page-loading')).not.toBeInTheDocument()
  })

  it('idle shows neither', () => {
    render(<FilterBar {...base} progress={null} loading={false} />)
    expect(screen.queryByTestId('page-loading')).not.toBeInTheDocument()
    expect(screen.queryByTestId('filter-progress')).not.toBeInTheDocument()
  })
})
