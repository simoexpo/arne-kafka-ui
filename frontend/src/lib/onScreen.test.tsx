import { describe, expect, it } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import { liveObserverCount, putOnScreen } from '../test/fake-intersection-observer'
import { useOnScreen } from './onScreen'

function Probe({ attached = true, renders }: { attached?: boolean; renders?: { count: number } }) {
  const [observe, onScreen] = useOnScreen()
  if (renders) renders.count += 1
  return (
    <>
      <p data-testid="verdict">{onScreen ? 'on screen' : 'off screen'}</p>
      {attached && <div ref={observe} />}
    </>
  )
}

describe('useOnScreen', () => {
  it('renders its component once to mount and once more for the first report, never in between', async () => {
    const renders = { count: 0 }

    render(<Probe renders={renders} />)
    await waitFor(() => expect(screen.getByTestId('verdict')).toHaveTextContent('on screen'))

    expect(renders.count).toBe(2)
  })

  it('is off screen until the browser first reports, which it does a moment after mounting', async () => {
    render(<Probe />)

    expect(screen.getByTestId('verdict')).toHaveTextContent('off screen')
    await waitFor(() => expect(screen.getByTestId('verdict')).toHaveTextContent('on screen'))
  })

  it('follows the element as it leaves and re-enters the screen', async () => {
    render(<Probe />)
    await waitFor(() => expect(screen.getByTestId('verdict')).toHaveTextContent('on screen'))

    putOnScreen(() => false)
    expect(screen.getByTestId('verdict')).toHaveTextContent('off screen')

    putOnScreen(() => true)
    expect(screen.getByTestId('verdict')).toHaveTextContent('on screen')
  })

  it('observes an element that is only attached later', async () => {
    const { rerender } = render(<Probe attached={false} />)
    expect(screen.getByTestId('verdict')).toHaveTextContent('off screen')

    rerender(<Probe attached />)

    await waitFor(() => expect(screen.getByTestId('verdict')).toHaveTextContent('on screen'))
  })

  it('is off screen again once its element is detached', async () => {
    const { rerender } = render(<Probe />)
    await waitFor(() => expect(screen.getByTestId('verdict')).toHaveTextContent('on screen'))

    rerender(<Probe attached={false} />)

    expect(screen.getByTestId('verdict')).toHaveTextContent('off screen')
  })

  it('stops observing when the component goes away', () => {
    const before = liveObserverCount()
    const { unmount } = render(<Probe />)
    expect(liveObserverCount()).toBe(before + 1)

    unmount()

    expect(liveObserverCount()).toBe(before)
  })
})
