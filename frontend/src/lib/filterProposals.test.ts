import { describe, expect, it } from 'vitest'
import { proposalsAreOptional, proposalsFor } from './filterProposals'

describe('proposalsFor', () => {
  it('prefix of key proposes both key operators', () => {
    expect(proposalsFor('k', [])).toEqual(['key:', 'key='])
    expect(proposalsFor('key', [])).toEqual(['key:', 'key='])
  })

  it('prefix of value proposes operators plus bare value. when no fields known', () => {
    expect(proposalsFor('val', [])).toEqual(['value:', 'value=', 'value.'])
  })

  it('prefix of value proposes ALL field rows instead of value. when fields known', () => {
    const fields = ['a', 'b', 'c', 'd', 'e', 'f']
    expect(proposalsFor('val', fields)).toEqual(['value:', 'value=', 'value.a', 'value.b', 'value.c', 'value.d', 'value.e', 'value.f'])
  })

  it('value. prefix filters fields by typed path, uncapped, no operator rows', () => {
    const fields = ['customer.id', 'customer.name', 'status']
    expect(proposalsFor('value.cus', fields)).toEqual(['value.customer.id', 'value.customer.name'])
    expect(proposalsFor('value.customer.id', fields)).toEqual([])
  })

  it('prefix matching is case-insensitive, proposals stay canonical lowercase', () => {
    expect(proposalsFor('KEY', [])).toEqual(['key:', 'key='])
    expect(proposalsFor('Val', [])).toEqual(['value:', 'value=', 'value.'])
    expect(proposalsFor('VALUE.cus', ['customer.id', 'status'])).toEqual(['value.customer.id'])
  })

  it('array fields propose with [] and complete a typed [] or ANY numeric index', () => {
    const fields = ['items[].qty', 'items[].sku', 'nums[]']
    expect(proposalsFor('value.items[].s', fields)).toEqual(['value.items[].sku'])
    expect(proposalsFor('value.items[]', fields)).toEqual(['value.items[].qty', 'value.items[].sku'])
    expect(proposalsFor('value.items.2.s', fields)).toEqual(['value.items.2.sku'])
    expect(proposalsFor('value.items.10.', fields)).toEqual(['value.items.10.qty', 'value.items.10.sku'])
    expect(proposalsFor('value.num', fields)).toEqual(['value.nums[]'])
    expect(proposalsFor('value.nums[]', fields)).toEqual([]) // fully typed
    expect(proposalsFor('value.nums.3', fields)).toEqual([]) // fully typed via index
  })

  it('a bare fragment proposes every field whose path contains it', () => {
    const fields = ['status', 'user.id', 'user.name']
    expect(proposalsFor('nam', fields)).toEqual(['value.user.name'])
    expect(proposalsFor('NAM', fields)).toEqual(['value.user.name'])
    expect(proposalsFor('user.n', fields)).toEqual(['value.user.name'])
    expect(proposalsFor('us', fields)).toEqual(['value.status', 'value.user.id', 'value.user.name'])
    expect(proposalsFor('betty', fields)).toEqual([])
  })

  it('a key prefix keeps its operator rows first, then the fields containing it', () => {
    expect(proposalsFor('k', ['sku', 'status'])).toEqual(['key:', 'key=', 'value.sku'])
  })

  it('after value. a fragment from the middle of a path is proposed after the front completions', () => {
    const fields = ['name', 'status', 'user.name']
    expect(proposalsFor('value.nam', fields)).toEqual(['value.name', 'value.user.name'])
    expect(proposalsFor('value.name', fields)).toEqual(['value.user.name'])
    expect(proposalsFor('value.', fields)).toEqual(['value.name', 'value.status', 'value.user.name'])
  })

  it('a fragment carrying an operator proposes nothing', () => {
    expect(proposalsFor('a=1', ['"a=1"', 'a'])).toEqual([])
    expect(proposalsFor('e:f', ['"e:f"'])).toEqual([])
    expect(proposalsFor('a<b', ['a<b'])).toEqual([])
    expect(proposalsFor('a>b', ['a>b'])).toEqual([])
  })

  it('a path already typed in full is not proposed again, whatever the case of the prefix', () => {
    expect(proposalsFor('VALUE.name', ['name', 'user.name'])).toEqual(['value.user.name'])
  })

  it('no proposals for empty, quoted, or completed-operator input', () => {
    expect(proposalsFor('', ['a'])).toEqual([])
    expect(proposalsFor('"key', ['a'])).toEqual([])
    expect(proposalsFor('key:', ['a'])).toEqual([])
    expect(proposalsFor('value.a:x', ['a'])).toEqual([])
    expect(proposalsFor('banana', ['a'])).toEqual([])
  })

  it('a lone ! is part of a name, not an operator', () => {
    expect(proposalsFor('wow!', ['wow!'])).toEqual(['value.wow!'])
    expect(proposalsFor('value.wo', ['wow!'])).toEqual(['value.wow!'])
    expect(proposalsFor('value.wow!', ['wow!', 'x.wow!'])).toEqual(['value.x.wow!'])
    expect(proposalsFor('value.wow!=1', ['wow!'])).toEqual([])
  })
})

describe('proposalsAreOptional', () => {
  it('text that is a search in its own right only gets offers', () => {
    expect(proposalsAreOptional('nam')).toBe(true)
    expect(proposalsAreOptional('status')).toBe(true)
  })

  it('the start of a key or value expression is still being composed', () => {
    expect(proposalsAreOptional('k')).toBe(false)
    expect(proposalsAreOptional('VAL')).toBe(false)
    expect(proposalsAreOptional('value.sta')).toBe(false)
    expect(proposalsAreOptional('')).toBe(false)
  })
})
