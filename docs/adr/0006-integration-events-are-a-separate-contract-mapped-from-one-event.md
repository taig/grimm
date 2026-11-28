# Integration events are a separate public contract, mapped from one event

Superseded by ADR 0012: v0 has no integration events or relays.

What a bounded context publishes to other systems is declared apart from its events: an integration event has its own name, version and schema, and a pure mapping from one stored event, which may skip. A relay, running on the automation runtime, hands the mapped envelopes to a `Publisher` port in batches, in position order, with one batch in flight. We chose this over publishing the internal events, or over an automation whose port request is the payload, because a published shape is a promise to consumers that internal events must stay free to break: an internal upcast or a new event version must never reach them. A payload that is a pure function of one event is also deterministic, so a replay publishes the same envelopes with the same ids.

## Consequences

- The mapping reads the event alone: no projections, no ports, no enrichment. A consumer that needs state the event doesn't hold gets it from a dedicated internal event the application emits.
- A published schema may not contain `personal`, and an event set that does is refused when it is built. Once a value leaves the system it cannot be shredded, so only surrogate ids cross, and erasure has nothing to propagate. Disclosing personal values with an erasure notice stays possible later, because it only loosens a refusal.
- An integration event is a `(name, version)` pair declared on its own, with no upcasters. A breaking change declares the next version beside the old one, and the relay publishes both until the application deletes the old one.
- A consumer dedupes on `(id, type)`, where `id` is the source event's id. Copy-and-transform keeps event ids, so the key survives it. No sequence position is published, because positions change under copy-and-transform.
- A relay has no `concurrency` window, unlike an automation. That is what keeps delivery in position order, which a feed's consumer expects. Throughput comes from batch size.
- Delivery is at-least-once (ADR 0004): the checkpoint advances past a batch only after `publish` succeeds, and a raised error stops the relay and redelivers the whole batch.
