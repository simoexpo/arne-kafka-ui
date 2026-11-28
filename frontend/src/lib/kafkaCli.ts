// The kafka-cli command that does what an Arne action would — what a cluster
// that has not opted into edits hands the user instead, and what an editable
// one shows alongside the button, so the change is reproducible by hand.

import type { SaslInfo } from '../api/types'

export interface Connection {
  bootstrap: string
  // With SASL the tool needs the credentials from a properties file Arne
  // never writes: the command names one, and `clientProperties` drafts it
  // with the credentials left for the user to fill in.
  sasl: SaslInfo | null
}

// A tarball install ships the tools as `kafka-*.sh`; a package or Confluent
// install drops the suffix.
export type CliFlavour = 'bare' | 'sh'

export type ResetTarget =
  | { to: 'earliest' }
  | { to: 'latest' }
  | { to: 'offset'; offset: number }
  | { to: 'timestamp'; timestamp_ms: number }
  // One offset per partition, read from a CSV the user writes out — the
  // file names the topics, so the command carries no topic flag.
  | { to: 'file'; file: string }

export function resetOffsetsCommand(
  conn: Connection,
  group: string,
  topic: string | null,
  target: ResetTarget,
  flavour: CliFlavour = 'bare',
): string {
  return [
    flavour === 'sh' ? 'kafka-consumer-groups.sh' : 'kafka-consumer-groups',
    `--bootstrap-server ${conn.bootstrap}`,
    conn.sasl !== null ? '--command-config client.properties' : null,
    `--group ${shellWord(group)}`,
    '--reset-offsets',
    target.to === 'file' ? null : topic === null ? '--all-topics' : `--topic ${shellWord(topic)}`,
    targetFlag(target),
    '--execute',
  ]
    .filter((part) => part !== null)
    .join(' ')
}

function targetFlag(target: ResetTarget): string {
  switch (target.to) {
    case 'earliest':
      return '--to-earliest'
    case 'latest':
      return '--to-latest'
    case 'offset':
      return `--to-offset ${target.offset}`
    case 'timestamp':
      return `--to-datetime ${kafkaDateTime(target.timestamp_ms)}`
    case 'file':
      return `--from-file ${shellWord(target.file)}`
  }
}

export function clientProperties(sasl: SaslInfo): string {
  const module = sasl.mechanism === 'PLAIN'
    ? 'org.apache.kafka.common.security.plain.PlainLoginModule'
    : 'org.apache.kafka.common.security.scram.ScramLoginModule'
  return [
    `security.protocol=${sasl.tls ? 'SASL_SSL' : 'SASL_PLAINTEXT'}`,
    `sasl.mechanism=${sasl.mechanism}`,
    `sasl.jaas.config=${module} required username="<username>" password="<password>";`,
  ].join('\n')
}

export function resetOffsetsCsv(rows: { topic: string; partition: number; offset: number }[]): string {
  return rows.map((r) => `${r.topic},${r.partition},${r.offset}`).join('\n')
}

// yyyy-MM-ddTHH:mm:ss.SSSXXX, the one form of --to-datetime that carries its
// zone, stated in UTC so the command means the same on any machine.
function kafkaDateTime(ms: number): string {
  return `${new Date(ms).toISOString().replace('Z', '')}+00:00`
}

function shellWord(word: string): string {
  return /^[A-Za-z0-9._:,=@/-]+$/.test(word) ? word : `'${word.replace(/'/g, `'\\''`)}'`
}

