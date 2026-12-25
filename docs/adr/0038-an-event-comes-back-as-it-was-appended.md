# An event comes back as it was appended

Extends ADR 0037, which has a store refuse what Postgres can't hold, to what a store holds but can't give back. Extended by ADR 0040 to the rows of read models, to tags, to the order of the keys of an object and to the form of a number. The last two consequences leave the order and the rows open. Amended by ADR 0044: an imported event brings the time it was recorded, which is truncated alike.

A store keeps an event for good, and everything it answers is folded from its events. So an event that doesn't come back as it was appended is worse than one that is refused. Two kinds of them didn't.

**An event that its own schemas don't read again.** An event type's schema is meant to round trip, but nothing held it to that: otter's encoder writes any value of its type, and only its decoder checks one. It writes a `Double` that isn't finite as the text `"Infinity"`, which it doesn't read as a number, and it writes a value that breaks a constraint the schema declares, such as an empty text where one is required. Such an event was appended by both stores, unless an inline read model folded it, and from then on every decision that read it, every runner and every rebuild failed at it for good.

Now an append decodes what it encoded, the event's data and its metadata, before anything is stored. An event that doesn't decode is a `Defect.Unreadable`, and nothing is appended.

**The time an event was recorded.** Postgres keeps a `timestamptz` to the microsecond, and rounds what is finer. An inline read model folds an event as it is appended, before Postgres rounded it, so a row held one time after the append and another after a rebuild, up to half a microsecond later than the clock said. The in-memory store kept every digit. A store takes the time from its `Clock[F]` (ADR 0030), whose `realTime` may tell nanoseconds. Those of cats-effect's `IO` and of ZIO tell microseconds today, so only another clock, or a scenario that pins such a time, led there.

Now a store truncates the time to the microsecond where it takes it, as ADR 0021 does for the date-times that lookups compare, and does the same to the time a scenario's event was recorded. So the envelope a command answers with, every read and every fold hold the same time in every store. It holds for each time a store reads from its clock: the `now` a command is supplied with and the times of the runner lock as well.

We chose decoding every event over:

- **Refusing a `Double` that isn't finite.** It is the case that showed the gap, but one of many. Every constraint a schema declares is another.
- **Comparing the decoded event with the one that was appended.** It would also find a schema that loses something without failing. But data without structural equality, such as an array, never equals its copy, and neither does a value that its schema normalizes, so events that come back well enough would be refused.
- **Checking the schemas once, when the event model is declared.** Whether a schema reads what it writes depends on the value.

## Consequences

- Each append decodes its events once more. A small event took about a microsecond, as long as encoding it did, while an append to Postgres takes milliseconds.
- `Defect.Unreadable` names the event type, whether its data or its metadata is at fault, and what the schema asks for, such as `*.type double`. It quotes neither the value, nor what a parser says of it, nor the path to it, since an object's keys may be personal (ADR 0036).
- An application that wants to refuse such a value with a rejection checks it when it decides. The defect is the last resort.
- The events of a scenario's history don't raise the defect. They are decoded before they are appended already, and a scenario with one that doesn't decode is reported as invalid.
- An event is checked as the JSON that the store writes. Postgres keeps an object's keys in an order of its own, so an event whose schema reads the order of an object's keys still comes back in another order from there.
- The state of a read model isn't checked. A row that its schema doesn't read again is still stored, and fails every fetch and every later fold of it, until a new version of the read model builds it again.
