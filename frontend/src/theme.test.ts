/// <reference types="node" />
import { readFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'

const sources = import.meta.glob(['./**/*.{ts,tsx}', '!./**/*.test.{ts,tsx}'], { query: '?raw', import: 'default', eager: true }) as Record<
  string,
  string
>

const stylesheet = readFileSync(`${import.meta.dirname}/index.css`, 'utf8')

function blockOf(selector: ':root' | '.dark' | '@theme inline'): string {
  const start = stylesheet.indexOf(`${selector} {`)
  if (start === -1) throw new Error(`no "${selector}" block in the colour file`)
  return stylesheet.slice(start).split('}')[0]
}

const namesDeclaredIn = (selector: ':root' | '.dark') => [...blockOf(selector).matchAll(/--([a-z0-9-]+):/g)].map(([, name]) => name)

const namesGivenToTailwind = () => [...blockOf('@theme inline').matchAll(/--color-([a-z0-9-]+): var\(--\1\);/g)].map(([, name]) => name)

const PAINTED = '(?:bg|border(?:-[trblxyse])?|fill|stroke|outline|divide|ring-offset|ring|shadow|from|via|to)'
const NEUTRAL_SHADE = '(?:(?:zinc|neutral|gray|slate|stone)-\\d+|black|white)(?:/\\d+)?(?![\\w-])'
const NEUTRAL_FOR_THE_DARK_THEME = `dark:(?:[a-z-]+:)*${PAINTED}-${NEUTRAL_SHADE}`
const WHITE_BACKGROUND = '(?<![\\w-])(?:[a-z-]+:)*bg-white(?![\\w-])'
// White on purpose in both themes, where every other white is the light page.
const WHITE_IN_BOTH_THEMES = ['./components/Switch.tsx']

const found = (pattern: string, text: string) => [...text.matchAll(new RegExp(pattern, 'g'))].map((match) => match[0])

const written = (pattern: string, skipping: readonly string[] = []) =>
  Object.entries(sources)
    .filter(([file]) => !skipping.includes(file))
    .flatMap(([file, text]) => found(pattern, text).map((match) => `${file}: ${match}`))

describe('the named colours', () => {
  it('the light theme, the dark theme and what Tailwind is given hold the same names', () => {
    const names = namesDeclaredIn(':root')

    expect(names.length).toBeGreaterThan(0)
    expect(namesDeclaredIn('.dark')).toEqual(names)
    expect(namesGivenToTailwind()).toEqual(names)
  })
})

describe('the sources', () => {
  it.each(['dark:bg-zinc-900', 'dark:hover:bg-zinc-800/70', 'dark:border-t-zinc-700', 'dark:fill-neutral-800', 'dark:bg-black'])(
    'a neutral painted for the dark theme would be caught: %s',
    (sample) => {
      expect(found(NEUTRAL_FOR_THE_DARK_THEME, `class="p-2 ${sample} text-sm"`)).toEqual([sample])
    },
  )

  it.each(['dark:text-zinc-400', 'dark:bg-red-950', 'bg-zinc-400', 'focus:border-zinc-500'])(
    'text, accents and light neutrals are let through: %s',
    (sample) => {
      expect(found(NEUTRAL_FOR_THE_DARK_THEME, `class="p-2 ${sample} text-sm"`)).toEqual([])
    },
  )

  it('are read, components and plain scripts alike', () => {
    const files = Object.keys(sources)

    expect(files.filter((file) => file.endsWith('.tsx')).length).toBeGreaterThan(20)
    expect(files.filter((file) => file.endsWith('.ts')).length).toBeGreaterThan(20)
  })

  it('paint no neutral for the dark theme by hand: neutrals come from the named colours', () => {
    expect(written(NEUTRAL_FOR_THE_DARK_THEME)).toEqual([])
  })

  it('paint no white background by hand, bar the ones that are white in both themes', () => {
    expect(written(WHITE_BACKGROUND, WHITE_IN_BOTH_THEMES)).toEqual([])
    for (const file of WHITE_IN_BOTH_THEMES) expect(found(WHITE_BACKGROUND, sources[file]), file).not.toEqual([])
  })
})
