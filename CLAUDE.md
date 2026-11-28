# Arne — Kafka UI

Fast, reliable Kafka UI for developers: topic monitoring + message lookup.
Read-only by default; a cluster opts into each action on its own
(`actions.reset_offsets`, `actions.publish`): offsets are reset only after a
preview, messages are never published on a topic whose subject holds a
schema, and the group page always hands out the kafka-cli reset command. The code and its tests are the
specification — there is no separate design document to keep in sync.

## Stack

- Backend: Rust — axum, tokio, rust-rdkafka. Lives in `backend/`.
- Frontend: React 19 + TypeScript + Vite, TanStack Router/Query, Tailwind. Lives in `frontend/`.
- Single repo, single Docker image; frontend dist embedded in the binary via rust-embed.
- No database. State is in Kafka or in memory only.

## Non-negotiable working rules

- **Always TDD.** Test first, watch it fail, then implement. No exceptions, ever.
- **Git:** commands are fine, but **NEVER push.** Pushing is the maintainer's
  decision, asked for and granted explicitly, every time — finishing the work
  is not an implicit yes. Anyone else (human or agent) works on a branch and
  opens a PR.
- **Commit messages:** short and clear, one line. No Co-Authored-By, no
  session links, no generated-with trailers, no long bodies.

## Product principles

- Speed and trustworthy data above all — the point of Arne is a Kafka UI whose
  numbers you can act on, and which says so when it does not know.
- **Every broker call is demand-driven, shared and bounded.** Load follows
  the refresh policy, never the number of viewers, tabs, topics or groups.
  An idle cluster costs zero calls. State a change's scale cost — in calls,
  as a function of brokers/topics/partitions/groups — before building it.
- Never show stale data silently: every metric carries its sample timestamp.
- Errors render in the failing panel; one broken cluster never blanks the page.
- Search must show real progress (known total up front), stream results, and
  be cancellable. No zombie scans.
- Decode failures are shown, never silently skipped.

## Dev commands

`just dev`, `just test`, `just docker` — see the `justfile`.

## Releasing

A release is a PROMOTION, never a rebuild: every main merge publishes the
image `main-<sha>`, and tagging renames those exact tested bits.

1. Wait for the commit's main build to be green.
2. `git tag vX.Y.Z && git push origin vX.Y.Z` (the maintainer pushes).
3. CI retags that commit's `main-<sha>` image as `X.Y.Z`, `X.Y` and `latest`
   in seconds. Tagging a commit with no green main build fails fast
   ("manifest unknown") — promote after green, rerun the job if you raced it.

The app's corner shows the build's commit; version names live on the Docker
tags and GitHub releases.
