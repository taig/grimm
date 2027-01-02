# An automation is switched off in the settings of the nodes

Implements the enable flag of the v0 spec (#54, user stories 94 and 95) and the `Disabled` runner state carried over from #69 (#73). Amends ADR 0009 and ADR 0025, under which `store.status` is read from the backend alone, so that every node answers alike. Amended by ADR 0065: a switched-off automation keeps what it set aside as well, and `store.status` shows it. Amended by ADR 0069: it keeps its pause as well, and `store.status` shows `Disabled` over it. Amended by ADR 0071: a job is switched off the same way, in `Store.Settings.jobs`, and goes on with what is open once it is on again. Amended by ADR 0074: `store.status` shows a job as `Disabled` too, and beside that what it would have to do. Whether something is switched off is still the one thing that it reads from the settings.

An automation is switched off and on through `Store.Settings.automations`, an `enabled` flag per automation beside its `concurrency`, and nowhere else. A switched-off automation stays registered, so its checkpoint stays where it is, and once a node starts with it switched on again, it handles every event that triggered it meanwhile. No node that shares those settings runs it, `store.settle` doesn't run it either, and `store.status` reports it as `Disabled`, a state it reads from the settings of the node it is asked on, not from the backend.

We chose settings over a flag stored in the registry and switched through the store, such as `store.disable(automation)`. Operational settings are kept out of the event model so that tuning never changes a fingerprint, and the flag is tuning like the window beside it: an operator switches an automation off while a provider is down, then on again, through the same configuration and deploy they change everything else with. A stored flag would need an API, a migration and an answer to who may call it, for no gain while one code version and one configuration run at a time (ADR 0010).

## Consequences

- Nodes that are started with different settings disagree about whether an automation is switched off. `store.status` shows the asking node's view, so it can report `Disabled` for an automation that another node, with other settings, runs. Keeping every node's settings the same is the operator's job, as keeping one code version is.
- Switching an automation off or on takes a restart of the nodes. Nothing needs to be read from the backend while the runners run.
- `store.step` still steps a switched-off automation: a test that takes one step means to.
- A failure recorded for an automation before it was switched off stays recorded, and `store.status` shows `Disabled` over it.
