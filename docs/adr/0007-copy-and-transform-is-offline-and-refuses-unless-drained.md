# Copy-and-transform is offline: the source is frozen, and a copy refuses unless every runner is drained

Superseded by ADR 0012: v0 has no copy-and-transform.

A copy-and-transform freezes the source store, so that every `append` and every runner refuses, and then loads its events into a fresh target. It checks the source's registry after the freeze and refuses to proceed, unfreezing the source again, if any automation or relay has a checkpoint behind the head. The operator stops command traffic, waits for the runners to go idle, and runs the copy again. We chose this over an online migration that copies while the application keeps appending and then catches up on the tail. Sequence positions change under a copy, so the tail needs a position map, and every runner checkpoint would have to be translated through it, which means writing checkpoints into the target's registry as well. Refusing is simpler than translating, and nothing is silently lost. A new store starts its automations and relays at the head, so an event they had not yet processed in the source would otherwise never be processed. The erasure runner cannot destroy a key halfway through a copy either, because the source is frozen. Downtime is the duration of the copy. That is acceptable for a last-resort migration, a physical purge, or a "wipe and remodel", and an online migration would be a new effort.

## Consequences

- A copy is not resumable. A failed or interrupted copy is dropped, as a new schema, and started again, with the source unfrozen after an abort. `Backend.load` is accepted only by a fresh store and ends with an explicit `finish`. A normal acquire refuses a target that was never finished, and refuses a frozen source.
- The operator drains before copying, and the refusal names each lagging runner and its lag. Automations issue commands, so they cannot drain once the source is frozen.
- The source stays frozen after a success. A rollback is to unfreeze it and point the configuration back, which loses whatever the target appended since.
- A dry run reads the source without freezing it and writes nothing, so decode and upcast failures show up before any downtime.
- The copy writes events only, plus the keys. Read models, the registry, fingerprints and checkpoints are derived, and the target's first acquire builds them (ADR 0002).
