import { describe, expect, it } from 'vitest'
import { render, screen } from '@testing-library/react'
import { Hint } from './Hint'

describe('Hint', () => {
  it('carries its explanation as the tooltip and as its accessible name', () => {
    render(<Hint text="replication factor" />)
    const hint = screen.getByRole('img', { name: 'replication factor' })
    expect(hint).toHaveAttribute('title', 'replication factor')
    expect(hint).toHaveAttribute('data-testid', 'hint')
  })

  it('draws the question mark without adding text to what it annotates', () => {
    render(<span data-testid="cell">unassigned<Hint text="nothing is consuming it" /></span>)
    expect(screen.getByTestId('cell').textContent).toBe('unassigned')
    expect(screen.getByTestId('hint').className).toContain("before:content-['?']")
  })

  it('leaves the pointer alone: a help cursor over a question mark reads as two question marks', () => {
    render(<Hint text="replication factor" />)
    expect(screen.getByTestId('hint').className).not.toContain('cursor-help')
  })
})
