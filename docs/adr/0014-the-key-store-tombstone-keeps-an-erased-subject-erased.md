# The key store's tombstone keeps an erased subject erased

Supersedes the erasure guard (#14, and the reference in ADR 0003).

No read in the append protects an erased subject. The key store does. Destroying a subject's key always leaves a tombstone, even when no key existed yet. The key store refuses to create a key for a tombstoned subject, so writing a `Revealed` value for it is a defect. The erasure runner destroys the key before it rebuilds the affected read model rows. We chose this over the erasure guard, which read every written subject's erasure events at the head and added them to the append condition. The guard added a read to every write of a personal value, more items to the append condition, and a third derivation path next to decision models and constraints. All it bought was refusing a write immediately rather than after the erasure runner's lag. A value written in that window is encrypted under a key that is about to be destroyed, so it reads `Shredded` from then on, in every fold and every rebuild.

## Consequences

- Between an erasure event and the erasure runner, commands can still write the subject's personal values, and decision models and folds still read them revealed. That window is the erasure runner's lag, which `store.status` shows.
- A command racing an erasure doesn't conflict. Its values become `Shredded` when the key is destroyed, or its append fails as a defect if the tombstone already exists.
- A missing key with no tombstone is still an error in `F`, never a silent `Shredded`.
