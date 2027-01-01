# v0 is scoped to the first application's must-haves

Supersedes ADRs 0006 and 0007, and amends ADRs 0005 and 0009. Amended by ADR 0065: a port-only automation with `concurrency = 1` is no longer an ordered outbox, because a later event may be handled before an earlier one that failed. Amended by ADR 0066: the runner lock is no lease anymore, but held by a connection. Amended by ADR 0067: `LISTEN`/`NOTIFY` wakeups are back for the runners and `follow`, on the connection that every node holds, and only waits poll.

The first application to be built on Grimm is an existing API that is to move onto it. Grimm v0 builds what that move needs and nothing that the survey of the API (#6) rated a nice-to-have. The simplification review of the v0 spec (#27) cut the following, each because no must-have needs it and adding it later doesn't break anything:

- **Integration events and relays** (ADR 0006). The first application publishes nothing. If it ever does, a port-only automation with `concurrency = 1` is an ordered, at-least-once outbox.
- **Copy-and-transform and retired event types** (ADR 0007). There is no history to reshape until the first application runs on Grimm. The explicit version literals stay, so adding the tool later is cheap.
- **otel4s spans, metrics and `TraceContext`** (amends ADR 0009). Signals and `store.status` are the only ways Grimm reports, and `status` already shows async lag.
- **`LISTEN`/`NOTIFY` wakeups** (amends ADR 0005). Runners, waits and `follow` poll. The direct listen connection goes; the key store keeps its own pool.
- **One lease per runner.** One runner lock per store decides which node runs all runners. The checkpoint compare-and-set remains the correctness guarantee.
- **Fingerprints on automations.** A changed automation keeps its checkpoint, as before, without reporting that its declaration changed.
- **`Lift[F, G]`.** `execute` and the waits return `F[Either[E, A]]`.
- **`compatible_from`, PgBouncer support** and the documentation they need. Grimm still records its internal schema version from the first release.
- **The built-in `nextFree`.** An application derives the next free value with an ordinary projection (ADR 0013).
- **The exported event model graph** and its `SPEC_*` specifications. The event model is already one value (ADR 0015). Encoding it as JSON later is additive.
- **Scala.js builds of the effectful modules.** `core` and `scenario` stay cross-built, so the pure interpreter and the Pure runner still run on JS.

## Consequences

- Without copy-and-transform, the history can't be rewritten. An event type's tags never change. A change of tags means a new event type, because envelopes carry the tags stored with each event, and a query item that names a newly added tag type would silently miss every older event. A store refuses an event type whose tags changed (ADR 0048).
- Running all runners on one node caps how many runners can work in parallel. Distributing them is a later, finer lock that doesn't touch any declaration.
- The first application's must-haves that the spec still covers: multi-tag appends with typed rejections and constraints, inline read models, guarded long-running automations, crypto-shredding for subjects with and without accounts, and schema evolution by upcasting.
