# A name stands for one tag type

Closes the gap that ADR 0040 left in its check of tags.

A tag is stored under the name of its tag type, and every read matches it by that name. Nothing stopped an event model from declaring two tag types of one name with different schemas: its events were tagged through one, and a read model was kept by the other. An append reads each tag back through the tag type its event type declares, so it took a value that the other one refuses, and an asynchronous read model kept by that one stopped there for good. Two that print one value differently are no better: a read by the one never finds what the other tagged.

`EventModel#validate` now refuses them as a `DuplicateTagType`, which names the tag type and, for each of the different ones, the elements that refer to it. It looks at the tags of event types, the subjects they erase and those of their personal values in every version, the values and holders of constraints, the parameters of decision models, what projections are kept by, the personal values in the rows of read models, and the bare tag types that narrow an automation's trigger.

**Two declarations are the same tag type if they have the same name and equal schemas,** or no schema, for a bare one. Those two decide what a tag is written as and read as, so it doesn't matter whether a function declares the tag type each time, whether one of them has a description, or whether only one is a subject. otter's schemas are equal if they are made of the same parts, where a function only equals itself. So two that are equal are certain to read and print alike.

We chose this over:

- **Refusing them at compile time.** The type of an event type holds the names of its tag types, and a schema is a value. Types could tell apart two tag types whose values have different types, but not two that read different texts into the same one, which is how a read model gets stopped. And the types of commands don't hold the projections they read.
- **Telling them apart by their declaration,** as decision models, projections and ports are. A tag type is a name and a schema and nothing else, so that would refuse declarations that can't disagree.
- **Comparing the JSON Schemas they render,** as a read model's fingerprint does. Two functions that parse differently render alike, so the clash would stay unseen exactly where a tag type refuses something of its own.
- **Having an append read a tag through every tag type of its name.** It would refuse the events of a model that is wrong before it has any, and still not see two that print differently.

## Consequences

- **A schema that is built anew for each declaration makes another tag type,** even if it reads alike, if a function or a validation is part of it: `def Place = tagType("Place", string(std.text.required))` is refused once two elements refer to it. A `val` for the tag type, or for its schema, is all it takes.
- **A codec written in place inside such a `def` equals itself on the JVM and doesn't on JS,** so that event model is valid on the one and refused on the other.
- **Personal values in what a command or a port takes and answers aren't looked at,** since a store doesn't keep them.
- **Event types are still told apart by their names alone.** A command may emit another event type of the name of one in the event set, with other tags, and `EventModel#validate` doesn't refuse it.
