import { describe, expect, it } from 'vitest'
import { render, screen, within } from '@testing-library/react'
import { Stat } from './Stat'

// OverviewPage.tsx and ConfigTab.tsx each used to define their own local `Stat`
// component with identical classes (text-xs label / text-xl font-semibold
// value) — nothing enforced they'd keep agreeing. This single shared
// component is the guarantee; no visual change is intended.
describe('Stat', () => {
  it('renders a label/value pair with a data-testid keyed by the label', () => {
    render(<Stat label="partitions" value="12" />)
    const stat = screen.getByTestId('stat-partitions')
    expect(stat).toHaveTextContent('partitions')
    expect(stat).toHaveTextContent('12')
  })

  it('label uses text-xs, value uses text-xl font-semibold', () => {
    render(<Stat label="partitions" value="12" />)
    expect(screen.getByText('partitions').className).toMatch(/\btext-xs\b/)
    const value = screen.getByText('12')
    expect(value.className).toMatch(/\btext-xl\b/)
    expect(value.className).toMatch(/\bfont-semibold\b/)
  })

  it('optionally warns the value red, e.g. for a non-zero under-replicated count', () => {
    render(<Stat label="under-replicated" value="3" warn />)
    expect(screen.getByText('3').className).toMatch(/text-red-600/)
  })

  it('explains itself through a question mark beside the label', () => {
    render(<Stat label="total lag" value="—" hint="no offset committed" />)
    const label = screen.getByText('total lag')
    expect(within(label).getByTestId('hint')).toHaveAttribute('title', 'no offset committed')
    expect(screen.getByTestId('stat-total lag')).not.toHaveAttribute('title')
  })

  it('shows no question mark when there is nothing to explain', () => {
    render(<Stat label="topics" value="4" />)
    expect(screen.queryByTestId('hint')).not.toBeInTheDocument()
  })

  it('does not warn by default', () => {
    render(<Stat label="topics" value="4" />)
    expect(screen.getByText('4').className).not.toMatch(/text-red-600/)
  })
})
