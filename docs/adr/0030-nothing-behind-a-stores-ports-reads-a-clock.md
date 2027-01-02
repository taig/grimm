# Nothing behind a store's ports reads a clock

Supersedes the last consequence of ADR 0024, which has the runner lock judge expiry by the database's `now()`, and in memory by the clock of `F`. Amended by ADR 0044: an imported event brings the time it was recorded, which no clock tells. Amended by ADR 0056: the runner lock is taken inside a transaction, which is refused once another application version holds the store. Amended by ADR 0066, under which the runner lock has no lease, so neither taking it nor reading its holder brings a time. Amended by ADR 0067: runners don't poll anymore, but what they rest until is due by the node's clock.

Nothing behind the `Backend` or `KeyStore` ports reads a clock: the node passes in every time they compare or keep, read from the same `Clock[F]` that stamps when an event is recorded. The runner lock is taken with `takeRunnerLock(node, at, lease)` and its holder read with `runnerLockHolder(at)`. The key store's tombstone keeps no time at all: the erasure event's recorded time already says when a subject was erased, and when its key was destroyed only says when the erasure runner got there. We chose this over the store's own clock so that every time-dependent behaviour of a store (lease expiry and failover, backoff, polling, waits) is driven by the node's clock alone, which a test controls, as Rhine's storage takes every timestamp as an argument.

The price is clock skew between nodes: a node whose clock runs ahead takes over a lease early. That stays harmless because the lock was never the correctness guarantee (ADR 0012): the checkpoint compare-and-set is, and automations are at least once (ADR 0004), so two nodes briefly running the runners only repeat work.

## Consequences

- The conformance suite tests what a backend promises without a clock, against every backend: the runner lock with fixed instants far from any clock a backend could read, so a backend that reads one fails it, and what runners do through `settle` and `step`, which run them without waiting.
- When runners run (the lease, failover, backoff, polling and waits) is tested on the in-memory store under a test clock, with the default settings, advancing it by the poll interval. It is deterministic only there: a test clock moves on without waiting for a database's I/O.
- Postgres keeps two end-to-end tests on the live clock: a node's runners catch an async read model up, and a standby takes over once the holder releases the lock.
- The `key` table loses `destroyed_at`, and a tombstone is a row without a key. The migration is rewritten in place, as nothing has been released (as in ADR 0028).
