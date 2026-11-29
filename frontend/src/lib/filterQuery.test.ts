import { describe, expect, it } from 'vitest'
import {
  isAwaitingFilterValue,
  isBeingComposed,
  isIncompleteFieldExpression,
  pageParamsUnder,
  parseFilterQuery,
  refinesFilter,
} from './filterQuery'
import type { MessageOut } from '../api/types'

const mk = (partition: number, offset: number, ts: number, text = `v${offset}`): MessageOut => ({
  partition, offset, timestamp_ms: ts, key: { encoding: 'utf8', text: `k${offset}`, schema_id: null, error: null },
  value: { encoding: 'utf8', text, schema_id: null, error: null }, headers: [],
})

const jsonRow = (text: string): MessageOut => {
  const m = mk(0, 1, 1, text)
  m.value!.encoding = 'json'
  return m
}

type SeededRandom = { below: (limit: number) => number; pick: <T>(from: readonly T[]) => T }

// mulberry32: stays within 32-bit integers, so no draw is lost to rounding.
function seededRandom(seed: number): SeededRandom {
  let state = seed
  const below = (limit: number) => {
    state = (state + 0x6d2b79f5) | 0
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state)
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed
    return Math.floor((((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296) * limit)
  }
  return { below, pick: (from) => from[below(from.length)] }
}

const GENERATED_NAMES = ['valueString', 'value_code', 'extension', 'url', 'user name', 'id', 'a.b', 'P&L', 'café', '7'] as const
const GENERATED_LEAVES = ['online', 'offline', 'valueString', 7, 12.5, true, null] as const
const FIELD_OPERATORS = [':', '=', '!=', '>'] as const
const GENERATED_VALUES = ['on', 'online', '7', '5', 'x'] as const
// Never a field name in the generated messages: in a path they can only
// reach an array by position, the case the text of a message cannot show.
const ARRAY_POSITIONS = ['0', '1'] as const
const SEARCH_PREFIXES = ['', 'value:', 'key:'] as const

function generatedJson(random: SeededRandom, depth: number): unknown {
  if (depth === 0 || random.below(4) === 0) return random.pick(GENERATED_LEAVES)
  if (random.below(3) === 0) return Array.from({ length: 1 + random.below(2) }, () => generatedJson(random, depth - 1))
  return Object.fromEntries(
    Array.from({ length: 1 + random.below(3) }, () => [random.pick(GENERATED_NAMES), generatedJson(random, depth - 1)]),
  )
}

type FieldOperator = (typeof FIELD_OPERATORS)[number]

function generatedFieldFilter(random: SeededRandom) {
  const names = Array.from({ length: 1 + random.below(3) }, () => random.pick([...GENERATED_NAMES, ...ARRAY_POSITIONS]))
  const anyElementAfter = names.map(() => random.below(3) === 0)
  const path = names.map((name, at) => (name.includes('.') ? `"${name}"` : name) + (anyElementAfter[at] ? '[]' : '')).join('.')
  const operator: FieldOperator = random.pick(FIELD_OPERATORS)
  const value = random.pick(GENERATED_VALUES)
  return { text: `value.${path}${operator}${value}`, path, names, anyElementAfter, operator, value }
}

function generatedTextSearch(random: SeededRandom) {
  const name = random.pick([...GENERATED_NAMES, ...ARRAY_POSITIONS])
  const from = random.below(name.length)
  const part = name.slice(from, from + 1 + random.below(name.length - from))
  const prefix = random.pick(SEARCH_PREFIXES)
  return { text: prefix + part.toUpperCase(), prefix }
}

describe('parseFilterQuery', () => {
  it('empty means no filter', () => {
    const f = parseFilterQuery('')
    expect(f.api).toBeNull()
    expect(f.predicate(mk(0, 1, 1))).toBe(true)
  })
  it('bare text is contains on key or value', () => {
    const f = parseFilterQuery('V2')
    expect(f.api).toEqual({ filter: 'contains', q: 'V2' })
    expect(f.predicate(mk(0, 2, 1, 'v2-x'))).toBe(true)
    expect(f.predicate(mk(0, 3, 1, 'nope'))).toBe(false)
  })
  it('key: and value: prefixes', () => {
    expect(parseFilterQuery('key:k7').api).toEqual({ filter: 'key_contains', q: 'k7' })
    expect(parseFilterQuery('value:foo').api).toEqual({ filter: 'value_contains', q: 'foo' })
  })
  it('key: and value: contains are now case-insensitive', () => {
    expect(parseFilterQuery('key:K7').predicate(mk(0, 7, 1))).toBe(true)
    expect(parseFilterQuery('value:V7').predicate(mk(0, 7, 1))).toBe(true)
  })
  it('key= is case-insensitive key equality', () => {
    expect(parseFilterQuery('key=K7').api).toEqual({ filter: 'key_eq', q: 'K7' })
    const p = parseFilterQuery('key=K7').predicate
    expect(p(mk(0, 7, 1))).toBe(true)
    expect(p(mk(0, 71, 1))).toBe(false)
  })
  it('value= is case-insensitive equality, semantic when both sides are JSON', () => {
    expect(parseFilterQuery('value=x').api).toEqual({ filter: 'value_eq', q: 'x' })
    const m = jsonRow('{"a": 1, "b": "X"}')
    expect(parseFilterQuery('value={"b":"x","a":1}').predicate(m)).toBe(true)
    expect(parseFilterQuery('value={"b":"x","a":2}').predicate(m)).toBe(false)
    expect(parseFilterQuery('value=HELLO').predicate(mk(0, 1, 1, 'hello'))).toBe(true)
  })
  it('value.path:q is field contains, value.path=q is field equality', () => {
    expect(parseFilterQuery('value.user.name:ali').api).toEqual({ filter: 'json_contains', q: 'ali', path: 'user.name' })
    expect(parseFilterQuery('value.user.id=42').api).toEqual({ filter: 'json_eq', q: '42', path: 'user.id' })
    const m = jsonRow('{"user":{"name":"Alice","id":42}}')
    expect(parseFilterQuery('value.user.name:ALI').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.user.id=42').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.user.id=43').predicate(m)).toBe(false)
  })
  it('the operator is the FIRST : or = after value.', () => {
    expect(parseFilterQuery('value.a:b=c').api).toEqual({ filter: 'json_contains', q: 'b=c', path: 'a' })
    expect(parseFilterQuery('value.a=b:c').api).toEqual({ filter: 'json_eq', q: 'b:c', path: 'a' })
  })
  it('bare path= no longer parses as a filter — it is a contains search', () => {
    expect(parseFilterQuery('a=b').api).toEqual({ filter: 'contains', q: 'a=b' })
    expect(parseFilterQuery('customer.id=42').api).toEqual({ filter: 'contains', q: 'customer.id=42' })
  })
  it('quoted input escapes the grammar into a literal contains', () => {
    expect(parseFilterQuery('"key:asd"').api).toEqual({ filter: 'contains', q: 'key:asd' })
    expect(parseFilterQuery('"a"b"').api).toEqual({ filter: 'contains', q: 'a"b' })
    expect(parseFilterQuery('"abc').api).toEqual({ filter: 'contains', q: '"abc' })
    expect(parseFilterQuery('""').api).toBeNull()
  })
  it('value. with no operator or empty path falls through to contains', () => {
    expect(parseFilterQuery('value.abc').api).toEqual({ filter: 'contains', q: 'value.abc' })
    expect(parseFilterQuery('value.:x').api).toEqual({ filter: 'contains', q: 'value.:x' })
  })
  it('JSON numbers compare as doubles, mirroring the server (1.0 equals 1)', () => {
    const m = jsonRow('{"qty":1}')
    expect(parseFilterQuery('value={"qty":1.0}').predicate(m)).toBe(true)
    expect(parseFilterQuery('value={"qty":2}').predicate(m)).toBe(false)
  })
  it('path scalars stringify via the double model, mirroring the server', () => {
    const m = jsonRow('{"amount":100.0,"id":12345678901234567890}')
    expect(parseFilterQuery('value.amount=100').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.amount=100.0').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.id=12345678901234567000').predicate(m)).toBe(true)
  })
  it('value.path: with empty needle means the field exists as a scalar', () => {
    const m = jsonRow('{"a":{"b":1},"c":"x"}')
    expect(parseFilterQuery('value.c:').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.a:').predicate(m)).toBe(false) // object, not scalar
    expect(parseFilterQuery('value.missing:').predicate(m)).toBe(false)
  })
  it('objects and arrays sitting AT the path never match', () => {
    const m = jsonRow('{"a":{"b":1},"list":[1]}')
    expect(parseFilterQuery('value.a=1').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.list:1').predicate(m)).toBe(false)
  })
  it('value= JSON needle against a non-JSON value falls back to text equality', () => {
    expect(parseFilterQuery('value={"a":1}').predicate(mk(0, 1, 1, 'not json'))).toBe(false)
    expect(parseFilterQuery('value={"a": 1}').predicate(jsonRow('{"a":1}'))).toBe(true)
  })
  it('array segments must be canonical integers, mirroring the server parser', () => {
    const m = jsonRow('{"items":["hit"]}')
    expect(parseFilterQuery('value.items.0:hit').predicate(m)).toBe(true)
    // Number(' ') coerces to 0 in JS; Rust's parse::<usize> rejects it — a
    // whitespace segment must be a no-match, not index 0.
    expect(parseFilterQuery('value.items. :hit').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.items.1e0:hit').predicate(m)).toBe(false)
  })
  it('operator prefixes match case-insensitively', () => {
    expect(parseFilterQuery('KEY:k7').api).toEqual({ filter: 'key_contains', q: 'k7' })
    expect(parseFilterQuery('Key=k7').api).toEqual({ filter: 'key_eq', q: 'k7' })
    expect(parseFilterQuery('VALUE=x').api).toEqual({ filter: 'value_eq', q: 'x' })
    expect(parseFilterQuery('Value.user.id=42').api).toEqual({ filter: 'json_eq', q: '42', path: 'user.id' })
    expect(parseFilterQuery('"KEY:k7"').api).toEqual({ filter: 'contains', q: 'KEY:k7' })
  })
  it('quoted path segments address fields with special characters, mirroring the server', () => {
    expect(parseFilterQuery('value."a.b"=1').api).toEqual({ filter: 'json_eq', q: '1', path: '"a.b"' })
    expect(parseFilterQuery('value.x."b=c":hi').api).toEqual({ filter: 'json_contains', q: 'hi', path: 'x."b=c"' })
    const m = jsonRow('{"a.b":1,"x":{"b=c":"hit","d:e":[7]}}')
    expect(parseFilterQuery('value."a.b"=1').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.x."b=c"=hit').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.x."d:e".0=7').predicate(m)).toBe(true)
    expect(parseFilterQuery('value."a.c"=1').predicate(m)).toBe(false)
  })
  it('isIncompleteFieldExpression flags value.-paths still missing their operator', () => {
    expect(isIncompleteFieldExpression('value.customer')).toBe(true)
    expect(isIncompleteFieldExpression('VALUE.customer')).toBe(true)
    expect(isIncompleteFieldExpression('value."a.b')).toBe(true)
    expect(isIncompleteFieldExpression('value.customer=1')).toBe(false)
    expect(isIncompleteFieldExpression('value."a.b":x')).toBe(false)
    expect(isIncompleteFieldExpression('val')).toBe(false)
    expect(isIncompleteFieldExpression('banana')).toBe(false)
  })
  it('isAwaitingFilterValue flags an operator with nothing after it', () => {
    for (const text of ['key:', 'key=', 'key!=', 'key>', 'key<=', 'value:', 'value=', 'value!=', 'value<', 'VALUE.a[].b=', 'value.a:', 'value.a!=', 'value.a>=']) {
      expect(isAwaitingFilterValue(text), text).toBe(true)
    }
  })
  it('isAwaitingFilterValue flags a half-typed != and a value of only spaces', () => {
    for (const text of ['key!', 'KEY!', 'value!', 'key: ', 'value.a=  ']) {
      expect(isAwaitingFilterValue(text), text).toBe(true)
    }
  })
  it('isAwaitingFilterValue lets through a typed value, plain text and quoted text', () => {
    for (const text of ['', 'key:a', 'key: a', 'value.a=1', 'value.a>=1', 'banana', 'a=', '""', '"key:"', '"key!"', 'monkey!', 'value.a']) {
      expect(isAwaitingFilterValue(text), text).toBe(false)
    }
  })
  it('numeric comparisons parse on all three targets, two-char operators first', () => {
    expect(parseFilterQuery('key>5').api).toEqual({ filter: 'key_cmp', q: '5', op: 'gt' })
    expect(parseFilterQuery('key>=5').api).toEqual({ filter: 'key_cmp', q: '5', op: 'gte' })
    expect(parseFilterQuery('value<10').api).toEqual({ filter: 'value_cmp', q: '10', op: 'lt' })
    expect(parseFilterQuery('value.amount<=100').api).toEqual({ filter: 'json_cmp', q: '100', path: 'amount', op: 'lte' })
    expect(parseFilterQuery('VALUE.amount>1e2').api).toEqual({ filter: 'json_cmp', q: '1e2', path: 'amount', op: 'gt' })
  })
  it('numeric comparison predicates mirror the server: non-numeric target or query is empty', () => {
    const m = jsonRow('{"amount":100.5,"qty":"42","name":"abc"}')
    expect(parseFilterQuery('value.amount>100').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.amount>100.5').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.amount>=100.5').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.qty>41').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.name>1').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.amount>abc').predicate(m)).toBe(false)
    const plain = { ...mk(0, 1, 1, '7'), key: { encoding: 'utf8' as const, text: '42', schema_id: null, error: null } }
    expect(parseFilterQuery('key>41').predicate(plain)).toBe(true)
    expect(parseFilterQuery('value>=7').predicate(plain)).toBe(true)
    expect(parseFilterQuery('value<7').predicate(plain)).toBe(false)
    const quotedPath = jsonRow('{"a.b":5}')
    expect(parseFilterQuery('value."a.b">4').predicate(quotedPath)).toBe(true)
  })
  it('a comparison operator completes an expression for the hold rule', () => {
    expect(isIncompleteFieldExpression('value.amount>')).toBe(false)
    expect(isIncompleteFieldExpression('value.amount')).toBe(true)
  })
  it('!= parses on all three targets and mirrors = exactly, negated', () => {
    expect(parseFilterQuery('key!=k7').api).toEqual({ filter: 'key_neq', q: 'k7' })
    expect(parseFilterQuery('Value!=x').api).toEqual({ filter: 'value_neq', q: 'x' })
    expect(parseFilterQuery('value.status!=open').api).toEqual({ filter: 'json_neq', q: 'open', path: 'status' })
    const m = jsonRow('{"status":"Open","qty":2}')
    expect(parseFilterQuery('value.status!=closed').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.status!=OPEN').predicate(m)).toBe(false)
    expect(parseFilterQuery('value!={"qty":2,"status":"open"}').predicate(m)).toBe(false)
    expect(parseFilterQuery('value!={"qty":3,"status":"open"}').predicate(m)).toBe(true)
    expect(parseFilterQuery('key!=k9').predicate(mk(0, 7, 1))).toBe(true)
    expect(parseFilterQuery('key!=K7').predicate(mk(0, 7, 1))).toBe(false)
  })
  it('!= never asserts about unreadable content, and a lone ! stays literal', () => {
    const nullKey = { ...mk(0, 1, 1), key: null }
    expect(parseFilterQuery('key!=a').predicate(nullKey)).toBe(false)
    const err = mk(0, 1, 1, 'x')
    err.value!.encoding = 'decode_error'
    expect(parseFilterQuery('value!=a').predicate(err)).toBe(false)
    const j = jsonRow('{"a":{"b":1}}')
    expect(parseFilterQuery('value.missing!=x').predicate(j)).toBe(false)
    expect(parseFilterQuery('value.a!=x').predicate(j)).toBe(false) // object, not scalar
    expect(parseFilterQuery('hello!world').api).toEqual({ filter: 'contains', q: 'hello!world' })
    expect(isIncompleteFieldExpression('value.a!=')).toBe(false)
    expect(isIncompleteFieldExpression('value.a!')).toBe(true)
  })
  it('[] any-element marker mirrors the server: some element satisfies the leaf', () => {
    const m = jsonRow('{"items":[{"sku":"aaa","qty":1},{"sku":"BBB","qty":7}],"nums":[1,2,3]}')
    expect(parseFilterQuery('value.items[].sku=bbb').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.items[].sku=ccc').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.items[].sku:b').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.items[].qty>5').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.items[].qty>7').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.nums[]=2').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.items[].sku!=aaa').predicate(m)).toBe(true)
  })
  it('[] edges mirror the server: empty/non-array never match, quoted stays literal', () => {
    const m = jsonRow('{"empty":[],"notarray":5,"nested":[[1,2],[3]],"same":[5,5],"items[]":1}')
    expect(parseFilterQuery('value.empty[]=1').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.notarray[]=5').predicate(m)).toBe(false)
    expect(parseFilterQuery('value.nested[][]=3').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.same[]!=5').predicate(m)).toBe(false)
    expect(parseFilterQuery('value."items[]"=1').predicate(m)).toBe(true)
    expect(parseFilterQuery('value.nested.0.1=2').predicate(m)).toBe(true)
  })
  it('decode-error values never content-match', () => {
    const f = parseFilterQuery('AAEC')
    const m = mk(0, 1, 1, 'AAECAw==')
    m.value!.encoding = 'decode_error'
    expect(f.predicate(m)).toBe(false)
    const eq = parseFilterQuery('value=AAECAw==')
    expect(eq.predicate(m)).toBe(false)
  })
})

describe('refinesFilter', () => {
  const api = (text: string) => parseFilterQuery(text).api!

  it('longer contains text refines the shorter one it includes, whatever the case', () => {
    expect(refinesFilter(api('ta'), api('tag'))).toBe(true)
    expect(refinesFilter(api('ta'), api('TAG'))).toBe(true)
    expect(refinesFilter(api('ag'), api('tag'))).toBe(true)
    expect(refinesFilter(api('key:fo'), api('key:foo'))).toBe(true)
    expect(refinesFilter(api('value:fo'), api('value:foo'))).toBe(true)
    expect(refinesFilter(api('value.user.name:be'), api('value.user.name:bet'))).toBe(true)
  })

  it('shorter or unrelated text does not refine', () => {
    expect(refinesFilter(api('tag'), api('ta'))).toBe(false)
    expect(refinesFilter(api('tag'), api('tab'))).toBe(false)
  })

  it('another kind or another field does not refine', () => {
    expect(refinesFilter(api('ta'), api('key:tag'))).toBe(false)
    expect(refinesFilter(api('value.user.name:be'), api('value.user.id:bet'))).toBe(false)
  })

  it('a field filter refines a text search for part of a field name in its path', () => {
    expect(refinesFilter(api('valueS'), api('value.extension[].extension[].valueString:online'))).toBe(true)
    expect(refinesFilter(api('value:exten'), api('value.extension[].url=x'))).toBe(true)
    expect(refinesFilter(api('NAME'), api('value.user.name!=bob'))).toBe(true)
    expect(refinesFilter(api('ag'), api('value.user.age>3'))).toBe(true)
  })

  it('every message such a field filter matches is matched by the text search', () => {
    const withTheField = jsonRow('{"extension":[{"extension":[{"valueString":"online"}]}]}')

    expect(parseFilterQuery('value.extension[].extension[].valueString:online').predicate(withTheField)).toBe(true)
    expect(parseFilterQuery('valueS').predicate(withTheField)).toBe(true)
  })

  describe('on generated messages, searches and field filters', () => {
    // A plain search matches the key too: a key holding a searched fragment
    // would make that search match every message, whatever its value holds.
    const KEY_NO_SEARCH_IS_PART_OF = '#'
    const FIELD_KIND_OF = { ':': 'json_contains', '=': 'json_eq', '!=': 'json_neq', '>': 'json_cmp' } as const
    const SEARCH_KIND_OF = { '': 'contains', 'value:': 'value_contains', 'key:': 'key_contains' } as const
    const build = () => {
      const random = seededRandom(20261125)
      const messages = Array.from({ length: 300 }, () => ({
        ...jsonRow(JSON.stringify(generatedJson(random, 3))),
        key: { encoding: 'utf8' as const, text: KEY_NO_SEARCH_IS_PART_OF, schema_id: null, error: null },
      }))
      const rounds = Array.from({ length: 20000 }, () => {
        const search = generatedTextSearch(random)
        const field = generatedFieldFilter(random)
        const searchParsed = parseFilterQuery(search.text)
        const fieldParsed = parseFilterQuery(field.text)
        if (searchParsed.api === null || fieldParsed.api === null) throw new Error(`not a filter: ${search.text} / ${field.text}`)
        const parsedAsTheKindsDrawn =
          searchParsed.api.filter === SEARCH_KIND_OF[search.prefix] && fieldParsed.api.filter === FIELD_KIND_OF[field.operator]
        if (!parsedAsTheKindsDrawn) throw new Error(`not parsed as the kind drawn: ${search.text} / ${field.text}`)
        return { search, field, searchParsed, fieldParsed, fieldFilter: fieldParsed.api, refines: refinesFilter(searchParsed.api, fieldParsed.api) }
      })
      return { messages, rounds, refinements: rounds.filter((round) => round.refines) }
    }
    let built: ReturnType<typeof build> | null = null
    const generated = () => (built ??= build())
    type Round = ReturnType<typeof build>['rounds'][number]
    const matchedBy = (round: Round) => generated().messages.filter((message) => round.fieldParsed.predicate(message))

    it('every generated field filter is parsed with the path, the value and the comparison it was drawn with', () => {
      for (const { field, fieldFilter } of generated().rounds) {
        expect(fieldFilter, field.text).toMatchObject({ path: field.path, q: field.value })
        if (field.operator === '>') expect(fieldFilter.op, field.text).toBe('gt')
        else expect(fieldFilter, field.text).not.toHaveProperty('op')
      }
    })

    it('every drawn path reaches the leaf of a message built from its names, with an array wherever any element was drawn', () => {
      const LEAF = 'the-leaf'
      const builtFrom = (field: Round['field']) =>
        field.names.reduceRight<unknown>((inner, name, at) => ({ [name]: field.anyElementAfter[at] ? [inner] : inner }), LEAF)

      for (const { field } of generated().rounds) {
        const reachesTheLeaf = parseFilterQuery(`value.${field.path}:${LEAF}`).predicate(jsonRow(JSON.stringify(builtFrom(field))))

        expect(reachesTheLeaf, field.path).toBe(true)
      }
    })

    it('whenever a field filter refines a text search, no message matches the filter and not the search', () => {
      for (const round of generated().refinements) {
        for (const message of matchedBy(round)) {
          expect(round.searchParsed.predicate(message), `${round.search.text} / ${round.field.text} / ${message.value?.text}`).toBe(true)
        }
      }
    })

    it('the refinements checked cover every operator with every value, each with a message that matches somewhere', () => {
      for (const operator of FIELD_OPERATORS) {
        const withTheOperator = generated().refinements.filter((round) => round.field.operator === operator)
        for (const value of GENERATED_VALUES) {
          expect(withTheOperator.some((round) => round.field.value === value), `${operator}${value}`).toBe(true)
        }
        expect(withTheOperator.some((round) => matchedBy(round).length > 0), operator).toBe(true)
      }
    })

    it('the refinements checked cover every field name, both array positions and the any-element marker in their paths', () => {
      for (const name of [...GENERATED_NAMES, ...ARRAY_POSITIONS]) {
        expect(generated().refinements.some((round) => round.field.names.includes(name)), name).toBe(true)
      }
      expect(generated().refinements.some((round) => round.field.anyElementAfter.some(Boolean))).toBe(true)
    })

    it('the refinements checked cover plain and value searches, and never a key search, though many were drawn', () => {
      const refinedWith = (prefix: string) => generated().refinements.filter((round) => round.search.prefix === prefix).length

      expect(refinedWith('')).toBeGreaterThan(0)
      expect(refinedWith('value:')).toBeGreaterThan(0)
      expect(refinedWith('key:')).toBe(0)
      expect(generated().rounds.filter((round) => round.search.prefix === 'key:').length).toBeGreaterThan(1000)
    })
  })

  it('a field filter does not refine a text search found in no single field name of its path', () => {
    expect(refinesFilter(api('online'), api('value.extension[].valueString:online'))).toBe(false)
    expect(refinesFilter(api('user.name'), api('value.user.name:bob'))).toBe(false)
    expect(refinesFilter(api('key:name'), api('value.user.name:bob'))).toBe(false)
  })

  it('a field filter does not refine a text search found only in an array position of its path', () => {
    expect(refinesFilter(api('12'), api('value.items.12.id:x'))).toBe(false)
  })

  it('a field filter does not refine a text search for characters the raw message may write another way', () => {
    expect(refinesFilter(api('café'), api('value.café:x'))).toBe(false)
    expect(refinesFilter(api('a/b'), api('value."a/b":x'))).toBe(false)
    expect(refinesFilter(api('p&l'), api('value.P&L.total:5'))).toBe(false)
    expect(refinesFilter(api("o'k"), api("value.o'k:x"))).toBe(false)
    expect(refinesFilter(api('a\\b'), api('value.a\\b:x'))).toBe(false)
  })

  it('a message whose serializer escaped such a character has the field and not the text', () => {
    const escapedByItsSerializer = jsonRow('{"P\\u0026L":{"total":5}}')

    expect(parseFilterQuery('value.P&L.total:5').predicate(escapedByItsSerializer)).toBe(true)
    expect(parseFilterQuery('p&l').predicate(escapedByItsSerializer)).toBe(false)
  })

  it('equality and comparison filters never refine by longer text', () => {
    expect(refinesFilter(api('key=fo'), api('key=foo'))).toBe(false)
    expect(refinesFilter(api('value.n>1'), api('value.n>10'))).toBe(false)
    expect(refinesFilter(api('key!=fo'), api('key!=foo'))).toBe(false)
    expect(refinesFilter(api('value.a!=x'), api('value.a!=xy'))).toBe(false)
  })
})

describe('isBeingComposed', () => {
  it('any text is, plain text too, while suggestions are open for it', () => {
    expect(isBeingComposed('valueS', { suggestionsOpen: true })).toBe(true)
  })

  it('plain text with no suggestion open is ready to search', () => {
    expect(isBeingComposed('valueS', { suggestionsOpen: false })).toBe(false)
  })

  it('a field with no operator yet is, whatever the suggestions', () => {
    expect(isBeingComposed('value.user.name', { suggestionsOpen: false })).toBe(true)
  })

  it('an expression still waiting for its value is, whatever the suggestions', () => {
    expect(isBeingComposed('key:', { suggestionsOpen: false })).toBe(true)
  })

  it('a finished expression with no suggestion open is ready to search', () => {
    expect(isBeingComposed('value.user.name:bob', { suggestionsOpen: false })).toBe(false)
  })
})

describe('pageParamsUnder', () => {
  const page = { direction: 'back' as const, limit: 100, anchor: 'latest' as const }

  it('no filter leaves the page request as it is', () => {
    expect(pageParamsUnder(null, page)).toEqual(page)
  })

  it('a text filter adds its kind and text', () => {
    expect(pageParamsUnder({ filter: 'key_contains', q: 'foo' }, page)).toEqual({ ...page, filter: 'key_contains', q: 'foo' })
  })

  it('a field filter adds its path, and a comparison its operator', () => {
    expect(pageParamsUnder({ filter: 'json_cmp', q: '3', path: 'user.age', op: 'gt' }, page)).toEqual({
      ...page,
      filter: 'json_cmp',
      q: '3',
      path: 'user.age',
      op: 'gt',
    })
  })
})
