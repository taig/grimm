# One code version writes to a store at a time

Superseded by ADR 0057, under which a new version builds beside the running one, so a deploy no longer stops the old nodes first. Supersedes ADR 0002. Amended by ADR 0056, under which a store knows which application version holds it, and refuses the writes of one that another version replaced.

Grimm v0 promises correctness only while every node that serves or runs against a store runs the same code. A deploy stops the old nodes and then starts the new ones. Acquiring the store registers every declared read model version, builds any new one from the event store, catches the others up to the head, makes each declared version current and drops the version it replaces, all before the node serves. Inline delivery folds the appended events into each inline read model that handles them, inside the append and under the store-wide lock. We chose this over ADR 0002's catch-up inside the append, which existed so that nodes running different code could share a store during a rolling deploy or a rollback. The simplification review of the v0 spec (#27) found that this promise did not hold and was the root of most of its correctness bugs:

- Every event version bump breaks it, because an old node can't read a version newer than its own. At about three schema changes a week (#6), that is the normal deploy.
- Erasure rebuilt only the versions the erasure runner's node declared, so the version kept for rollback kept a user's plaintext.
- The stable view followed the last node to start, so old nodes' edge SQL read the new version's shape mid-deploy.
- Catching up left-behind inline versions inside the append could fold minutes of events under the store-wide lock, or fail a legitimate command when a node restarted under traffic.

None of Grimm's goals (keep the whole history, keep application code about the domain, test against an in-memory store with Postgres's guarantees) needs nodes of different versions side by side.

## Consequences

- A deploy has downtime: from stopping the old nodes until the new ones finish building. Zero-downtime deploys are a later, separate design. They need event versions that are read before they are written, which nobody has designed.
- Each read model has exactly one current version. There is no version kept for rollback and no moving view: the view named after the read model always shows the current version. A rollback is a deploy of the old code, which rebuilds its version.
- Each event is folded into a row only if its position is greater than the position the row reflects. A rebuild and a lagging async catch-up can then never fold an event twice.
- A rebuild, such as the erasure runner's, folds the affected rows outside the store-wide lock up to a head *h*. It then takes the lock, folds the events after *h* for those rows only, and writes them.
- Acquire registers every declared runner at the head, if not registered yet, and deletes the registry rows of automations no longer declared. An automation that is removed and added again later starts at the head instead of resending everything since its removal.
- Two application versions that run at once are kept apart by the store: the one that started last holds it, and every write of the other is refused (ADR 0056). The operator still has to keep a replaced version from being started again.
