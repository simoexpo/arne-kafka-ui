// Rights that can change what they apply to: in a read-only tool, the one
// thing about a key worth noticing.
const MUTATING = new Set(['ALL', 'WRITE', 'CREATE', 'DELETE', 'ALTER', 'ALTER_CONFIGS', 'CLUSTER_ACTION', 'IDEMPOTENT_WRITE'])

export function isMutatingOp(op: string) {
  return MUTATING.has(op)
}

export function isMutating(operations: string[]) {
  return operations.some(isMutatingOp)
}
