# A name stands for one event type

Closes the gap that ADR 0041 left open: it has `EventModel#validate` refuse two tag types of one name, but not two event types.

An event is stored under the name of its event type, and everything finds it by that name. The compiler checks no more than the name either, so an event model could refer to a second event type named like one in its event set, wherever it refers to event types:

- **A command that emits it** tags and writes its events through the second one. Without the tags of the event set's one, no projection, decision model or constraint that looks for those tags finds the event. An append reads the data back through the event type it was emitted as (ADR 0038), so it also takes data that the event set's one doesn't read, and every later read of that event fails.
- **A projection that handles it** is given the data of the event set's one, typed as the second one's. The compiler has checked that the second one carries the tag type the projection is kept by, and says nothing about the one that is stored.
- **A constraint that is claimed or released by it** selects its values through paths and tags that were checked against the second one.
- **An automation that is triggered by it** builds its request and its input from data of another type, and is narrowed by bare tags the stored events may not carry.

`EventModel#validate` now refuses all of them as a `DuplicateEventType`, which names the event type and, for each of the different ones, the elements that refer to it. The event set is one of those elements, as `events`. It looks at what the event set holds, what commands emit, what claims and releases the values of constraints, whether they are registered or only read, what projections handle, however they are reached, and what triggers automations.

**An event type is only the same as itself.** Two declarations are two event types, even if they are written alike, and so is an event type with something declared on it afterwards, such as a description. Commands, constraints, decision models, projections, ports and the metadata are told apart in the same way.

We chose this over:

- **Comparing the name, the versions, the schemas and the tag types,** as ADR 0041 compares tag types. A tag type is a name and a schema of a text, which two declarations can share. An event type is more than that: its upcasters are functions, and so is what converts a record to the event's data. We declared such a record twice, and an upcaster twice, and neither was equal to its twin, on the JVM or on JS. So a comparison would refuse nearly every second declaration as well, but for a reason that is hard to see, and accept a few by chance.
- **Leaving out what can't be compared,** so that two event types with the same versions, tags and rendered JSON Schemas are one. Two upcasters that disagree would pass, and only one of them is ever run.
- **Accepting one that differs in its description or in what it erases alone,** since neither changes how an event is written. The event set's one decides both, so what is declared on the other is lost without a word.
- **Refusing them at compile time.** The type of an event type holds its name, its data and the names of its tag types. A command could hold those instead of the names of what it emits, which would tell apart two event types with other data or other tags, but not with other schemas, versions or upcasters. And the type of a command doesn't hold the projections it reads, so `validate` would have to look anyway.

## Consequences

- **An event type is declared once, as a `val`, and everything refers to that one.** One that a `def` declares, or a class that is instantiated twice, is refused once two elements refer to it.
- **What a `decide` emits is still checked by its name alone.** `validate` sees the event types a command lists with `emits`, but not into the function, which may return an event of another one of that name. The same goes for the events a store is seeded with and those a scenario is given.
