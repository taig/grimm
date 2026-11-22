# Automations are at-least-once: the checkpoint advance stays outside the append

An automation appends the command it issues, and only afterwards compare-and-sets its checkpoint past the triggering event. These are two steps, not one transaction. A crash between them makes the automation process that event again: it calls its port again and issues its command again. We chose this over passing the checkpoint advance into `Backend.append`, which would make the command exactly-once. A port is never exactly-once, so the gain would be limited to commands, and idempotency is already a property of decisions in Grimm. The in-append advance also conflicts with the window of events in flight: the checkpoint can only move to an event once every earlier event has finished, so a combined advance would need a completion record per event and a wider `append`.

## Consequences

- A command issued by an automation must tolerate redelivery. Its `decide` sees its own earlier effect and returns a no-op `Accept` with no events, or a rejection the automation drops. The sample shows this with a translation completed twice for the same hash.
- `Backend.append` keeps its shape. Automations use the plain checkpoint advance with compare-and-set that the erasure runner already uses.
- A port must tolerate being called again for the same event, for example a mail sent twice. That is accepted as at-least-once.
