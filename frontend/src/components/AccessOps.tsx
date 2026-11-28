import { describeOp, isMutatingOp, type AccessResource } from './access'

// The operations a key holds on something, as the broker's authorizer
// reports them (KIP-430).
export function AccessOps({ on, operations }: { on: AccessResource; operations: string[] | null }) {
  if (operations === null) return null
  return (
    <ul data-testid="access-ops" className="flex flex-wrap gap-1 font-mono text-xs">
      {operations.map((op) => (
        <li key={op} title={describeOp(op, on)} data-mutating={isMutatingOp(op) ? 'true' : 'false'}
          className={isMutatingOp(op)
            ? 'rounded bg-amber-100 px-1.5 py-0.5 text-amber-900 dark:bg-amber-900/40 dark:text-amber-200'
            : 'rounded bg-zinc-100 px-1.5 py-0.5 dark:bg-zinc-800'}>
          {op}
        </li>
      ))}
    </ul>
  )
}
