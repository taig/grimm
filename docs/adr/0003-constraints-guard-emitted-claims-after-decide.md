# Constraints guard the emitted claims after the decision

Amended by ADR 0013 (guard semantics, release by holder, no `nextFree`), ADR 0014 (no erasure guard) and ADR 0016 (a value's holders are a dependent read, so `holder` is no projection).

A constraint, such as a unique slug or the last administrator, is declared on the event types that claim and release its value. It is not attached to the commands that emit those event types. After `decide`, the runtime takes the values the emitted events claim or release, reads the constraint for each value the command's reads don't already cover (up to the same head), and folds the emitted events onto it. If the bound is broken, it returns the constraint's rejection. Otherwise it adds those query items to the append condition. We chose this over attaching a constraint to each command and reading it before `decide` by an input path, because a command that emits a claim and forgets the attachment would quietly break the invariant. Declaring the constraint once on the event types guards every command that can emit a claim, the erasure of a last administrator included. It is the same mechanism the erasure guard already uses.

## Consequences

- A command's rejection type is computed, not just listed. `execute` and the pure interpreter add the rejection of every registered constraint on an event type the command emits, so constraints are registered beside the event set.
- A command that emits a claim its reads don't cover pays a second read, at the head it already read at.
- A constraint never rewrites the emitted events. "Find the holder" and "the next free value" are reads of projections derived from the constraint, which `decide` uses before it emits.
- Constraint state is never stored. A constraint declared over existing history isn't verified at startup, and a value that history already holds twice rejects its next claim.
