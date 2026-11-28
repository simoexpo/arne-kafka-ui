// Rights that can change what they apply to: in a read-only tool, the one
// thing about a key worth noticing.
const MUTATING = new Set(['ALL', 'WRITE', 'CREATE', 'DELETE', 'ALTER', 'ALTER_CONFIGS', 'CLUSTER_ACTION', 'IDEMPOTENT_WRITE'])

export function isMutatingOp(op: string) {
  return MUTATING.has(op)
}

export function isMutating(operations: string[]) {
  return operations.some(isMutatingOp)
}

export type AccessResource = 'cluster' | 'topic' | 'group'

// What each right lets the key do to the thing it is reported on, in the
// words of the action a user would take — not Kafka's own definitions.
const MEANING: Record<AccessResource, Record<string, string>> = {
  cluster: {
    ALL: 'every operation on this cluster',
    CREATE: 'create topics',
    DELETE: 'delete topics',
    ALTER: 'change ACLs and reassign partitions',
    DESCRIBE: 'list topics and groups, read cluster metadata',
    CLUSTER_ACTION: 'broker-to-broker operations: replication, controlled shutdown',
    DESCRIBE_CONFIGS: 'read broker configuration',
    ALTER_CONFIGS: 'change broker configuration',
    IDEMPOTENT_WRITE: 'produce with an idempotent producer',
  },
  topic: {
    ALL: 'every operation on this topic',
    READ: 'consume from this topic',
    WRITE: 'produce to this topic',
    CREATE: 'create this topic',
    DELETE: 'delete the topic, or records from it',
    ALTER: 'add partitions',
    DESCRIBE: 'read its partitions and offsets',
    DESCRIBE_CONFIGS: 'read its configuration',
    ALTER_CONFIGS: 'change its configuration',
  },
  group: {
    ALL: 'every operation on this group',
    READ: 'join the group and commit offsets, which is what a reset does',
    DELETE: 'delete the group',
    DESCRIBE: 'read its members and committed offsets',
  },
}

// A right with no words here gets no tooltip: the chip still shows the name
// the broker reported.
export function describeOp(op: string, on: AccessResource): string | undefined {
  return MEANING[on][op]
}
