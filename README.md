<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/wordmark-dark.svg">
  <img src="docs/images/wordmark-light.svg" alt="Arne" width="380">
</picture>

**A Kafka UI for monitoring and message lookup.**

Built to be fast, gentle with your brokers, and honest about what it knows —
and when it knew it.

[![CI](https://github.com/simoexpo/arne-kafka-ui/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/simoexpo/arne-kafka-ui/actions/workflows/ci.yml) [![Docker Hub](https://img.shields.io/docker/v/simoexpo/arne-kafka-ui?logo=docker&label=docker%20hub&sort=semver)](https://hub.docker.com/r/simoexpo/arne-kafka-ui) [![Image size](https://img.shields.io/docker/image-size/simoexpo/arne-kafka-ui/latest?logo=docker&label=image)](https://hub.docker.com/r/simoexpo/arne-kafka-ui) [![Rust](https://img.shields.io/badge/rust-stable-000000?logo=rust)](https://www.rust-lang.org/) [![React](https://img.shields.io/badge/react-19-149eca?logo=react)](https://react.dev/) [![License](https://img.shields.io/badge/license-Apache--2.0-4a4661)](LICENSE)

<img src="docs/images/hero-messages.png" alt="Browsing and live-tailing a topic in Arne" width="900">

</div>

---

## The aim

Arne aims to be a Kafka UI you can leave pointed at production: numbers you
can act on, an honest “don’t know” where that is the truth, and as little
load on the cluster as we can manage.

That takes deliberate work, because some numbers in Kafka are harder to state
truthfully than they look:

- A topic's "message count" is a subtraction of two offsets. Sample them a
  moment apart and the answer was never true at any instant.
- Consumer lag is a subtraction too, and a partition whose head could not be
  read drops silently out of the sum — under-reporting the backlog.
- The legacy `DescribeGroups` API reports a KIP-848 consumer group as `Dead`
  with no members while it is consuming happily. (Verified against Kafka 4.3:
  `kafka-consumer-groups --describe` says Stable, the API says Dead.)
- Every one of these numbers is stale by the time it reaches a screen. The only
  question is whether the screen admits it.

Arne is built around two rules:

**Say what is known, and when it was measured.** Every metric carries the
timestamp of its sample. A total that cannot be computed completely says so:
lag summed from a partial snapshot renders as `≥ 4.2k`, never as a confident
total. A partition no live member owns is labelled `unassigned`, because lag
nobody is draining is worth seeing. A message that fails to decode appears in
the results, loudly, instead of vanishing.

**Cost the brokers as little as possible.** Every broker call is demand-driven,
shared and bounded: nothing polls in the background, nothing samples a topic
nobody is looking at, and a second viewer of a page someone just loaded costs
the brokers nothing — asserted by tests against the broker's own request
counts. Load follows the refresh policy rather than the number of open tabs
or the size of the cluster. When nobody is looking, the
only traffic left is the Kafka client library's own periodic housekeeping.

<div align="center">
<img src="docs/images/tour.gif" alt="A tour of Arne: overview, topics, live tail, an opened message, filtering, publishing, consumer groups" width="900">
</div>

## Quick start

```bash
cat > config.yaml <<'YAML'
clusters:
  - name: local
    bootstrap: localhost:9092
server: { port: 8080 }
YAML

docker run -p 8080:8080 -v $(pwd)/config.yaml:/etc/arne/config.yaml simoexpo/arne-kafka-ui:latest
```

Open <http://localhost:8080>. That is the whole installation: one container, no
database, no agent, no sidecar. State lives in Kafka or in memory, nowhere else.
Images are published for `linux/amd64` and `linux/arm64`, both built natively.

SASL, TLS and Schema Registry are configured in the same file — see
[`config.example.yaml`](config.example.yaml). Passwords can be given as
`${ENV_VAR}` and are redacted from every log line and error message.

Arne is a viewer unless a cluster opts into an action: `actions.reset_offsets:
true` lets it reset consumer group offsets, `actions.publish: true` lets it
publish messages. Without the first, the group page hands you the matching
kafka-cli command instead; without the second, there is no publish button.
Publishing is text only: a topic whose subject holds a schema is refused,
with the reason, because Arne does not encode against a schema.

## What it does

|  | |
|---|---|
| **Overview** | Cluster health, brokers, and the topics worth looking at first |
| **Topics** | Partitions, replication, and the worst partition's in-sync count — flagged when ISR < RF |
| **Messages** | Browse, filter and live-tail. Jump to an offset, a timestamp, the beginning or now |
| **Filtering** | `key=`, `value:`, JSON paths (`value.customer.id=42`), negation, numeric comparison. The box suggests the fields seen in the loaded messages, and when the loaded window already holds every match a filter narrows it in place instead of reading again |
| **Decoding** | JSON, Avro, Protobuf and Schema Registry-framed payloads — failures shown, never skipped |
| **Actions** | Each behind its own per-cluster opt-in: reset a group's offsets (earliest, latest, an offset, an instant) after a per-partition preview, and publish messages — single or a list, or a text message sent again from its row. A keyed message lands on the partition a Java or librdkafka producer would choose. Elsewhere, the matching kafka-cli command |
| **Access** | What the configured credentials may do on the cluster, on each topic and on each group, as the brokers report it |
| **Consumers** | Groups, state, protocol, members and lag; per-partition ownership, idle members, unassigned partitions |
| **Schemas** | Subjects, versions, compatibility level and a compatibility checker |
| **Multi-cluster** | As many as you like in one config; one broken cluster never blanks the page |

<div align="center">
<img src="docs/images/consumers.png" alt="Consumer groups with lag and protocol" width="440">
<img src="docs/images/group-detail.png" alt="A consumer group's members and per-partition ownership" width="440">
</div>

### Scope today

Arne observes: cluster, topics, messages, consumer groups and schemas. It
writes in two guarded ways, each a per-cluster opt-in: resetting a consumer
group's offsets and publishing text messages. Creating or altering topics,
ACLs and schemas is not there.

### Kafka 4 and KIP-848

Groups on the new consumer protocol are described through their coordinator,
so their state, members, assignor and per-partition ownership come through
intact. This is worth doing: read via the legacy `DescribeGroups` API, the
same group comes back as `Dead` with no members while it is consuming
happily, so that API alone is not enough to describe a modern group.

## How it works

- **One binary.** Rust and axum, with the React frontend embedded via
  `rust-embed`. No web server to configure, no node process in production.
- **Nothing polls in the background.** Throughput sampling, lag, group
  descriptions — all triggered by a request that needs them, all cached per
  cluster and shared by every viewer.
- **Pages ask for what they show.** Lag is fetched for the rows on screen,
  never per topic, per partition or per group across the cluster.
- **Bindings for what the client library skipped.** `DescribeCluster`,
  `ListOffsets`, `ListConsumerGroups`, `DescribeConsumerGroups` and
  `ListConsumerGroupOffsets` are bound directly to librdkafka, replacing
  per-broker fan-outs and per-partition loops with single batched calls.
- **Broker traffic is observable.** `/api/clusters/<name>/broker-calls`
  exposes what librdkafka counted itself sending, per broker and per API
  (enable per cluster with `broker_call_stats_ms`), so a page's cost is a
  number rather than an opinion.

## Development

Requires Rust (stable), Node 20.19+, Docker, and optionally
[`just`](https://github.com/casey/just).

```bash
cp config.example.yaml config.yaml   # then point it at your cluster(s)

just dev              # backend on :8080 + vite dev server (proxies /api to it)
just test             # backend + frontend test suites
just lint             # clippy + oxlint + type check
just docker           # build the production image
just playground       # local Kafka + schema registry + demo producers
just smoke            # end-to-end smoke check (needs Google Chrome)
```

Without `just`:

```bash
(cd backend && cargo run -- ../config.yaml) &   # dev
(cd frontend && npm run dev) &

cd backend && cargo test                        # test
cd frontend && npx vitest run

cd backend && cargo clippy --all-targets -- -D warnings   # lint
cd frontend && npm run lint && npx tsc -b

docker build -t arne-kafka-ui:dev .             # image
docker compose -f docker-compose.dev.yml up -d  # playground
node scripts/smoke.mjs                          # smoke
```

### The playground

`just playground` brings up two independent local Kafka brokers (ports 9092 and
9093), a schema registry against the first, and demo producers writing JSON to
`demo-orders` (`cleanup.policy=delete`), `demo-users` (compact) and
`demo-audit` (compact+delete), plus consumer groups — including one on the
KIP-848 protocol with two members — so every page has something real to show.
Point `config.yaml` at `localhost:9092` and/or `localhost:9093`.

The advertised listeners assume Docker Desktop, which resolves
`host.docker.internal`. On plain Docker Engine on Linux, add
`extra_hosts: ["host.docker.internal:host-gateway"]` to the `kafka` and
`kafka2` services, or give each broker a dual listener instead.

### How this codebase works

- **Always TDD.** Test first, watch it fail, then implement. The tests are the
  specification; there is no design document to drift out of date.
- **The code is the documentation.** Reasoning lives next to what it explains,
  where it cannot rot separately.
- Conventions and product principles: [`CLAUDE.md`](CLAUDE.md).

## Contributing

Issues and pull requests are welcome. Please keep the TDD rule and run
`just test && just lint` before opening a PR.

## License

[Apache-2.0](LICENSE).

## Credits

Wordmark font: [Cinzel](https://fonts.google.com/specimen/Cinzel) by Natanael
Gama, SIL Open Font License 1.1, bundled via `@fontsource`.

Arne is named after a ~~princess~~ bird.
