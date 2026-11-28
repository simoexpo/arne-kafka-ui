// A space in a name filter means "and": every term must appear somewhere in
// the name, in any order, case ignored. Topic names cannot hold whitespace
// (the broker only allows [a-zA-Z0-9._-]); group ids and subjects may, but
// never do in practice, and such a name still matches, since each of its
// words is a term it contains. A blank filter matches everything.
export function matchesEveryTerm(name: string, filter: string): boolean {
  const haystack = name.toLowerCase()
  return filter
    .toLowerCase()
    .split(/\s+/)
    .filter((term) => term !== '')
    .every((term) => haystack.includes(term))
}
