import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { AccessOps } from './AccessOps'

// Owner request 2026-11-05: each chip says what the right means, in plain
// words, for the thing it is reported on — READ on a group is the right to
// commit offsets, which is what a reset does; READ on a topic is consuming.
describe('AccessOps', () => {
  it('explains each right in the tooltip, for the resource it applies to', () => {
    render(<AccessOps on="group" operations={['READ', 'DESCRIBE', 'DELETE']} />)
    expect(screen.getByText('READ')).toHaveAttribute('title', expect.stringContaining('commit offsets'))
    expect(screen.getByText('DESCRIBE')).toHaveAttribute('title', expect.stringContaining('members'))
    expect(screen.getByText('DELETE')).toHaveAttribute('title', expect.stringContaining('delete the group'))
  })

  it('words the same right for a topic and for the cluster', () => {
    const { unmount } = render(<AccessOps on="topic" operations={['READ', 'WRITE', 'DELETE']} />)
    expect(screen.getByText('READ')).toHaveAttribute('title', expect.stringContaining('consume'))
    expect(screen.getByText('WRITE')).toHaveAttribute('title', expect.stringContaining('produce'))
    expect(screen.getByText('DELETE')).toHaveAttribute('title', expect.stringContaining('delete the topic'))
    unmount()
    render(<AccessOps on="cluster" operations={['CREATE', 'CLUSTER_ACTION', 'ALL']} />)
    expect(screen.getByText('CREATE')).toHaveAttribute('title', expect.stringContaining('create topics'))
    expect(screen.getByText('CLUSTER_ACTION')).toHaveAttribute('title', expect.stringContaining('broker'))
    expect(screen.getByText('ALL')).toHaveAttribute('title', expect.stringContaining('every'))
  })

  // Owner ruling 2026-11-05: a right with no words gets no tooltip at all,
  // not a tooltip that apologises.
  it('shows a right it has no words for as the broker named it, with no tooltip', () => {
    render(<AccessOps on="cluster" operations={['DESCRIBE_TOKENS']} />)
    const chip = screen.getByText('DESCRIBE_TOKENS')
    expect(chip).not.toHaveAttribute('title')
  })
})
