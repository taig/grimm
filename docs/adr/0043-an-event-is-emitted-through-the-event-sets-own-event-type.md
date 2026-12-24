# An event is emitted through the event set's own event type

Closes the gap that ADR 0042 left open: `EventModel#validate` refuses an event model that refers to a second event type of one name, but it can't look into a function.

A command lists the event types it emits, and its `decide` returns events. The type of an event only carries the name of its event type, so the compiler accepts an event of any event type of a listed name. We had a command list the event set's `Installed` and return an event of another `Installed`, one without tags. The event model was valid, and the store appended the event, which no read by its tag finds. Seeding a store with such an event worked as well.

Now both are refused as a `ForeignEvent`, which names the event type, and nothing is appended:

- **What a decision returns** is checked by the interpreter, right after the command decided. Every runner decides through it, so a scenario fails as a store does.
- **What a store is seeded with** is checked by the store, since no command decides it.

An event is fine if its event type is the very one that the event set holds, as ADR 0042 tells event types apart.

`ForeignEvent` is thrown, like whatever else a decision throws, and not returned. No caller can handle it, since it is a mistake in the declaration.

A store now raises in `F` whatever a command's own functions throw as it folds, decides and guards. Before, they threw inside a `flatMap`, and what that leads to is up to the effect. Under cats-effect's `IO` it is an error like any other. Under ZIO it is a defect that no error handling sees. There, one automation whose command threw ended every runner of its node, the erasure runner included. The node gave up the runner lock without a signal, and `status` went on to show the runners as running. Now that automation backs off and tries again, as for every other failure, until a deploy fixes the command, and the other runners go on.

We chose this over:

- **Checking it only as an event is appended.** The Pure runner appends nothing, so a scenario would pass where a store fails. And the constraint guard reads the data of the returned events before that, typed as the data of the event set's event type.
- **Having the type of an event carry its event type instead of the name.** Two event types of one type are only told apart by the types of their `val`s, such as `joined.type`. Scala widens those in a tuple, so `.emits(joined, left)` would lose them unless an application spells them out, and every function that returns an event would have to name them too.
- **Writing the event through the event set's event type of that name.** Its schema and its tag selectors take other data.

## Consequences

- **The mistake shows only once a decision returns such an event,** so it takes a scenario, or a test, that gets there.
- **The events a scenario is given aren't checked.** A scenario holds them as JSON, and every runner reads that through the event set's event type, which gives them their tags. One that doesn't decode makes the scenario invalid.
- Each event a decision returns is looked up among the event types of the event set, which compares references and nothing else.
