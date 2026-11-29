import { describe, expect, it } from 'vitest'
import { render, screen } from '@testing-library/react'
import { StalenessChip } from './StalenessChip'

describe('StalenessChip', () => {
  it('shows relative age', () => {
    render(<StalenessChip asOf={1_000_000} now={1_015_000} />)
    expect(screen.getByText('15s ago')).toBeInTheDocument()
  })
  it('shows placeholder when asOf is null', () => {
    render(<StalenessChip asOf={null} now={1_000} />)
    expect(screen.getByText('no data yet')).toBeInTheDocument()
  })
  it('keeps its label on one line however narrow its row gets', () => {
    render(<StalenessChip asOf={1_000_000} now={1_005_000} />)
    expect(screen.getByText('just now')).toHaveClass('whitespace-nowrap')
  })
  it('is "just now" and fresh within a poll cycle', () => {
    render(<StalenessChip asOf={1_000_000} now={1_005_000} />)
    const chip = screen.getByText('just now')
    expect(chip).toHaveAttribute('data-staleness', 'fresh')
  })
  it('turns amber and "aging" past 36s', () => {
    render(<StalenessChip asOf={1_000_000} now={1_040_000} />)
    const chip = screen.getByText('40s ago')
    expect(chip).toHaveAttribute('data-staleness', 'aging')
    expect(chip.className).toMatch(/amber/)
  })
  it('turns red and "stale" past 2m', () => {
    render(<StalenessChip asOf={1_000_000} now={1_180_000} />)
    const chip = screen.getByText('3m ago')
    expect(chip).toHaveAttribute('data-staleness', 'stale')
    expect(chip.className).toMatch(/red/)
  })
  it('stays quiet while refreshing even when the cached data is stale', () => {
    render(<StalenessChip asOf={1_000_000} now={1_180_000} refreshing />)
    const chip = screen.getByText('3m ago')
    expect(chip).toHaveAttribute('data-staleness', 'refreshing')
    expect(chip.className).not.toMatch(/red/)
    expect(chip.className).not.toMatch(/amber/)
  })
  it('turns red and "failed" immediately when the query errored', () => {
    render(<StalenessChip asOf={1_000_000} now={1_180_000} failed />)
    const chip = screen.getByText('3m ago')
    expect(chip).toHaveAttribute('data-staleness', 'failed')
    expect(chip.className).toMatch(/red/)
  })
  it('failed wins over refreshing when both are true', () => {
    render(<StalenessChip asOf={1_000_000} now={1_180_000} failed refreshing />)
    const chip = screen.getByText('3m ago')
    expect(chip).toHaveAttribute('data-staleness', 'failed')
    expect(chip.className).toMatch(/red/)
  })
  it.each([
    [40_000, 'fresh'],
    [108_000, 'fresh'],
    [109_000, 'aging'],
    [360_000, 'aging'],
    [361_000, 'stale'],
  ])('polled every 30s, data %i ms old is %s: the thresholds follow the poll', (age, tier) => {
    const { container } = render(<StalenessChip asOf={1_000_000} now={1_000_000 + age} polledEveryMs={30_000} />)

    expect(container.querySelector('[data-staleness]')).toHaveAttribute('data-staleness', tier)
  })
  it.each([
    [36_000, 'fresh'],
    [37_000, 'aging'],
    [120_000, 'aging'],
    [121_000, 'stale'],
  ])('polled every 10s unless told otherwise, data %i ms old is %s', (age, tier) => {
    const { container } = render(<StalenessChip asOf={1_000_000} now={1_000_000 + age} />)

    expect(container.querySelector('[data-staleness]')).toHaveAttribute('data-staleness', tier)
  })
  it('failed with no data yet still reports failed', () => {
    render(<StalenessChip asOf={null} now={1_000} failed />)
    const chip = screen.getByText('no data yet')
    expect(chip).toHaveAttribute('data-staleness', 'failed')
    expect(chip.className).toMatch(/red/)
  })
})
