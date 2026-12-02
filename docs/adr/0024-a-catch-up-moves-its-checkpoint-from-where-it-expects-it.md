# A catch-up moves its checkpoint from where it expects it

Implements the async delivery and runners of ADR 0010 (#68). Amends the v0 spec (#54), which has `catchUp(id, upTo, maxBatch)` beside a separate checkpoint compare-and-set. Amended by ADR 0026, which gives the erasure runner a registry row of its own, by ADR 0028, which drops the `grimm_` prefix of Grimm's own tables, and by ADR 0030, under which the runner lock judges expiry by the node's clock, passed in, rather than the database's `now()`, and by ADR 0031, which moves every checkpoint and failure, a read model version's too, into one registry, written by a single compare-and-set beside the catch-up.

A backend's `catchUp(readModel, from, upTo, maxBatch)` folds at most `maxBatch` of the events the read model handles after `from` and up to `upTo`, and moves the checkpoint in the same commit: to the last event it folded if the batch was full, else to `upTo`, even if nothing matched. It does so only if the checkpoint is still `from`, and otherwise writes nothing and returns nothing. We chose one operation that holds the compare-and-set over a catch-up that reads its own checkpoint and a separate compare-and-set, because a node that lost the runner lock without noticing yet is exactly a caller holding a stale `from`. As one operation, rows and checkpoint can never be written apart, and a stale holder's interference is a fixed interleaving every backend is tested on, not a race inside one backend's implementation.

In Postgres, the catch-up reads its batch, then moves the checkpoint with `UPDATE … WHERE position = from`, which takes the version's row in `grimm_read_model`, so catch-ups of one version take turns, and only then reads and writes the rows. In memory, it runs under the store-wide lock, as every change does.

## Consequences

- A runner reads the checkpoint before each step and goes on from wherever another catch-up left it. Acquire and the Store runner catch up the same way, in steps of `Store.Settings.batch`.
- A rebuild overwrites the rows it folds, whatever position they hold, because it folds them from the start up to the head, with the tail under the store-wide lock. Every catch-up's write is at or below that, so the fold-once rule makes it skip them.
- A runner's failure is recorded in `grimm_read_model` beside its checkpoint, as the position it failed at and the exception's class, and the catch-up that next advances the checkpoint clears it. `grimm_checkpoint` arrives with the runners that aren't read models.
- The runner lock is one row, `grimm_runner_lock`, taken or renewed by one `INSERT … ON CONFLICT … WHERE` that judges expiry by the database's `now()`. In memory, the clock of `F` stands in for the database's.
