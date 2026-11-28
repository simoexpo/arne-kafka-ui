import { describe, expect, it } from 'vitest'
import { render, screen } from '@testing-library/react'
import { DialogTitle } from './DialogTitle'

describe('DialogTitle', () => {
  it('the close button is a fixed square with the glyph centred, so its hover box sits on the ×', () => {
    render(<DialogTitle onClose={() => {}}>Title</DialogTitle>)
    const close = screen.getByRole('button', { name: 'close' })
    expect(close).toHaveClass('h-7', 'w-7', 'flex', 'items-center', 'justify-center')
    expect(close).not.toHaveClass('px-1.5', 'leading-none')
  })
})
