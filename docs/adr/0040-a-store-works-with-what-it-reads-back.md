# A store works with what it reads back

Extends ADR 0038, which has an append decode every event it encoded, to the rows of read models, to tags and to the order of the keys of an object.

A store encodes a value once and decodes it for good. ADR 0038 refuses an event that doesn't decode, and left two gaps between what a store keeps and what it gives back. We found a third while closing them. Each was seen on both stores, but for the second, which only Postgres has:

- **A row that its own schema doesn't read again.** A read model whose state requires a text that isn't empty folded an event into an empty one. The append succeeded. From then on every fetch of the row failed as a `Defect.UndecodableRow`, and every append that folds it as a `Defect.Unfoldable`, so its key could never be written again.
- **The order of the keys of an object.** `jsonb` keeps the keys of an object in an order of its own. So a schema that reads that order, such as `dictionary.list(string)`, read `List("a" -> …, "bb" -> …)` from Postgres where the in-memory store answered `List("bb" -> …, "a" -> …)`. Postgres didn't agree with itself either: an inline read model folds an event before it is stored, and a rebuild folds it after, so the row changed.
- **A tag that its own tag type doesn't read again.** A tag type may refuse a text that the event's data takes, such as an empty one. The event was appended, and every read model kept by that tag type failed at it for good, since its fold reads the key: an asynchronous one's runner stopped there.

Now a store works only with what it reads back:

1. **It writes the keys of every object in one order,** in an event's data and metadata and in a row, before anything decodes, folds or stores them: a shorter key first, counted in the bytes of UTF-8, and keys of one length by their bytes. That is the order Postgres keeps them in, so it gives back what it was given, and the in-memory store needs no rule of its own.
2. **It decodes what it wrote,** and goes on with the decoded value. A command's envelopes hold the data and metadata as every read answers them. A fold hands the decoded state to the next event, and derives the row's columns from it, so a lookup compares what the row answers with.
3. **It refuses what doesn't decode.** A row is a `Defect.Unfoldable`, like anything else a fold fails at: an inline read model fails the append, and an asynchronous one stops at the event. An event with a tag that its tag type doesn't read is a `Defect.Unreadable`, and nothing is appended.

The Pure runner reads the events of a scenario in that order too, so a scenario decides alike on every runner.

For the rows, we chose this over:

- **Storing the row and leaving the failure to its next reader,** as before. It keeps an asynchronous read model going for every other key. But the row is lost either way, nobody learns of it until someone reads it, and the next event for its key stops the read model all the same.
- **Decoding a row only once per batch,** before it is written. A state that is refused after one event may be fine after the next, so whether a fold fails would depend on how its events were batched, and a rebuild could store what an append refuses.

For the order of the keys, we chose this over:

- **The in-memory store ordering the keys on its own.** The two stores would agree, but an append and a rebuild still wouldn't.
- **Storing `json`, which keeps the text as it was written, instead of `jsonb`.** Lookups compare `jsonb`, and an application's own SQL over the views reads it.
- **The order of the alphabet.** Postgres would give the keys back in its own order, so every read would have to order them again.
- **Refusing a schema that reads the order.** Nothing in a schema says that it does.

## Consequences

- **What a fold costs.** Only the first event a batch folds into a row decodes what was stored, and every event after it starts from the state that was read back. So the check costs one more decode per row and batch, not per event. With the ordering, an event folded into a row of three fields took 1.2 µs instead of 1.0, and into a row with a list of a hundred objects 57 µs instead of 40 (Apple M3 Pro). Decoding every row twice took 73 µs for the latter. A rebuild pays the same per event, where reading the event from Postgres takes about 33 µs.
- **A schema that keeps the order of keys keeps this one.** An application whose order means something writes a list. What the initial state of a projection holds is never written, so it stays as it is declared.
- **A new version of a read model whose rows don't read again fails to build,** so the store doesn't start, and the version before it stays. Before, it started and failed at the reads.
- **An erasure that would leave a row unreadable stops the erasure runner,** as any fold that fails in a rebuild does. The key is destroyed by then, but the row keeps the values it held revealed until a new version of the read model builds it again. The store's status shows the runner backing off at that event.
- **An event is checked against the tag types its event type declares its tags with.** No read model is kept by another tag type of the same name, which could refuse such a tag: `EventModel#validate` refuses two of one name with different schemas (ADR 0041).
- **Postgres still gives back some numbers in another form:** `-0.0` as `0.0` and `1E+2` as `100`. They are equal as numbers, but a fold that prints them, or divides by them, tells them apart.
- On a database whose encoding isn't UTF-8, Postgres counts the bytes of that encoding, so it orders keys beyond ASCII differently.
