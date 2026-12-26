# A read model's fingerprint covers its declared data only

Implements the fingerprint of ADR 0015 for the acquire lifecycle of ADR 0010 (#64), replacing the list #38 gave. Amended by ADR 0057: only a version that is current is held to its fingerprint. One that was built but never became current is dropped by the next start and built anew, so it may change without a bump, against what the fourth consequence says. The version of the fifth one, which wasn't declared for a while, is still caught up, and the erasure runner starts over for it.

A read model's **fingerprint** hashes its name, the tag types it is kept by, the event types it handles, its state schema (as otter renders it to JSON Schema) and its initial state (encoded through that schema). Acquiring a store refuses to start, naming each read model, if a stored version's fingerprint differs from its declaration's at the same version. We chose this over also hashing the versions or schemas of the event types it handles, because upcasting exists so that every handler sees the current version's shape, and an event schema change is the normal deploy (about three a week, #6): rebuilding every read model that handles the type on each of them would make deploys slow for no change in the rows. The delivery is left out as well, because acquire catches every version up to the head whatever its delivery.

## Consequences

- A change to what a handler computes isn't detected, since a handler is code. Bumping the version for it stays the developer's job, and is the one way to rebuild a read model.
- A change to the state schema's documentation changes the fingerprint too, because the rendered JSON Schema carries it, so it needs a version bump although the rows would still read.
- Derived columns and indexes join the fingerprint with lookups (#15), as #38 intended.
- A version that was built but never made current, because a deploy failed, is refused like any other if its declaration changes without a bump: declaring the next version gets past it.
- Each inline version keeps a checkpoint in the registry that every append of an event it handles moves to the append's last event, so a version that stayed behind while it wasn't declared is caught up from where it stopped instead of served stale.
