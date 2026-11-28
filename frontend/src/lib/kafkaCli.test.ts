import { describe, expect, it } from 'vitest'
import { clientProperties, resetOffsetsCommand, resetOffsetsCsv } from './kafkaCli'

describe('resetOffsetsCommand', () => {
  const conn = { bootstrap: 'b1:9092,b2:9092', sasl: null }

  it('resets every topic of the group to the earliest offset', () => {
    expect(resetOffsetsCommand(conn, 'billing', null, { to: 'earliest' })).toBe(
      'kafka-consumer-groups --bootstrap-server b1:9092,b2:9092 --group billing --reset-offsets --all-topics --to-earliest --execute',
    )
  })

  it('scopes the reset to one topic when one is chosen', () => {
    expect(resetOffsetsCommand(conn, 'billing', 'orders', { to: 'latest' })).toContain('--topic orders --to-latest')
  })

  it('states a given offset and a given instant in the form the tool parses', () => {
    expect(resetOffsetsCommand(conn, 'billing', null, { to: 'offset', offset: 42 })).toContain('--to-offset 42')
    expect(resetOffsetsCommand(conn, 'billing', null, { to: 'timestamp', timestamp_ms: Date.UTC(2026, 10, 4, 9, 30, 0, 250) })).toContain(
      '--to-datetime 2026-11-04T09:30:00.250+00:00',
    )
  })

  it('names the tool with the .sh suffix only when asked, as a tarball install needs', () => {
    expect(resetOffsetsCommand(conn, 'billing', null, { to: 'earliest' }, 'sh')).toMatch(/^kafka-consumer-groups\.sh --bootstrap-server/)
    expect(resetOffsetsCommand(conn, 'billing', null, { to: 'earliest' }, 'bare')).toMatch(/^kafka-consumer-groups --bootstrap-server/)
  })

  const scram = { mechanism: 'SCRAM-SHA-512', tls: true }

  it('points a SASL cluster at a client properties file the user must supply', () => {
    expect(resetOffsetsCommand({ ...conn, sasl: scram }, 'billing', null, { to: 'earliest' })).toContain(
      '--command-config client.properties',
    )
  })

  it('writes that properties file out with the real mechanism and placeholders for the credentials', () => {
    expect(clientProperties(scram)).toBe([
      'security.protocol=SASL_SSL',
      'sasl.mechanism=SCRAM-SHA-512',
      'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="<username>" password="<password>";',
    ].join('\n'))
    expect(clientProperties({ mechanism: 'PLAIN', tls: false })).toBe([
      'security.protocol=SASL_PLAINTEXT',
      'sasl.mechanism=PLAIN',
      'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="<username>" password="<password>";',
    ].join('\n'))
  })

  it('takes per-partition targets from a CSV file, which then decides the topics', () => {
    expect(resetOffsetsCommand(conn, 'billing', 'orders', { to: 'file', file: 'reset.csv' })).toBe(
      'kafka-consumer-groups --bootstrap-server b1:9092,b2:9092 --group billing --reset-offsets --from-file reset.csv --execute',
    )
    expect(resetOffsetsCsv([
      { topic: 'orders', partition: 0, offset: 0 },
      { topic: 'orders', partition: 1, offset: 7 },
    ])).toBe('orders,0,0\norders,1,7')
  })

  it('quotes a group or topic name the shell would otherwise split', () => {
    expect(resetOffsetsCommand(conn, 'my group', 'a topic', { to: 'earliest' })).toContain("--group 'my group' --reset-offsets --topic 'a topic'")
  })
})

