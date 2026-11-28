import { describe, expect, it } from 'vitest'
import { matchesEveryTerm } from './nameMatch'

// A space in the filter means "and": every term must appear, in any order.
describe('matchesEveryTerm', () => {
  it('needs every whitespace-separated term somewhere in the name, in any order, ignoring case', () => {
    expect(matchesEveryTerm('public.Event.v1', 'public event')).toBe(true)
    expect(matchesEveryTerm('public.Event.v1', 'event   PUBLIC')).toBe(true)
    expect(matchesEveryTerm('public.Event.v1', 'public private')).toBe(false)
  })

  it('a group id that does hold a space (the broker allows it) is still found by its words', () => {
    expect(matchesEveryTerm('my group', 'my group')).toBe(true)
    expect(matchesEveryTerm('my group', 'group')).toBe(true)
  })

  it('an empty or blank filter matches everything', () => {
    expect(matchesEveryTerm('anything', '')).toBe(true)
    expect(matchesEveryTerm('anything', '   ')).toBe(true)
  })
})
