import { useEffect } from 'react'
import type { Published } from '../api/types'

const VISIBLE_MS = 6_000

export function PublishedNotice({ published, onExpire }: { published: Published[]; onExpire: () => void }) {
  useEffect(() => {
    const timer = setTimeout(onExpire, VISIBLE_MS)
    return () => clearTimeout(timer)
  }, [published, onExpire])
  return (
    <span role="status" className="text-sm text-emerald-700 dark:text-emerald-400">
      {publishedSummary(published)}
    </span>
  )
}

function publishedSummary(published: Published[]): string {
  if (published.length !== 1) return `published ${published.length} messages`
  const [only] = published
  return `published 1 message at p${only.partition}·${only.offset}`
}
