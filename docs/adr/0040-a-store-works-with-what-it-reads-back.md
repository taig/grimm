# A store works with what it reads back

Extends ADR 0038, which has an append decode every event it encoded, to the rows of read models, to tags, to the order of the keys of an object and to the form of a number.

A store encodes a value once and decodes it for good. ADR 0038 refuses an event that doesn't decode, and left two gaps between what a store keeps and what it gives back. We found two more while closing them. Two of the four were seen on both stores, and two come from what Postgres changes, so the stores differed:

- **A row that its own schema doesn't read again.** A read model whose state requires a text that isn't empty folded an event into an empty one. The append succeeded. From then on every fetch of the row failed as a `Defect.UndecodableRow`, and every append that folds it as a `Defect.Unfoldable`, so its key could never be written again.
- **The order of the keys of an object.** `jsonb` keeps the keys of an object in an order of its own. So a schema that reads that order, such as `dictionary.list(string)`, read `List("a" -> …, "bb" -> …)` from Postgres where the in-memory store answered `List("bb" -> …, "a" -> …)`. Postgres didn't agree with itself either: an inline read model folds an event before it is stored, and a rebuild folds it after, so the row changed.
- **The form of a number.** `jsonb` keeps a number as a `numeric`, which has no exponent and no negative zero. So `1E+2` came back from Postgres as `100` and `-0.0` as `0.0`, where the in-memory store gave back both as they were written. They are equal as numbers, but a fold that prints one, divides by it or reads the scale of a `BigDecimal` tells them apart, so there too an append and a rebuild left different rows. A personal value is encrypted, so Postgres kept its form and changed it only in the row it was folded into.
- **A tag that its own tag type doesn't read again.** A tag type may refuse a text that the event's data takes, such as an empty one. The event was appended, and every read model kept by that tag type failed at it for good, since its fold reads the key: an asynchronous one's runner stopped there.

Now a store works only with what it reads back:

1. **It writes JSON in one form,** the `NormalForm`, in an event's data and metadata and in a row, before anything decodes, folds or stores them. It is the form Postgres gives a `jsonb` back in, so it gives back what it was given, and the in-memory store needs no rule of its own:
   - The keys of an object are in one order: a shorter key first, counted in the bytes of UTF-8, and keys of one length by their bytes.
   - A number is written in plain digits, without an exponent, and a zero without a sign. The zeros after its decimal point stay:

     | Written | Kept |
     |---|---|
     | `-0`, `0e5` | `0` |
     | `-0.0` | `0.0` |
     | `1E+2`, `1.0e2` | `100` |
     | `1.00e1` | `10.0` |
     | `1.50` | `1.50` |
     | `1.0E-4` | `0.00010` |
     | `1E-7` | `0.0000001` |
2. **It decodes what it wrote,** and goes on with the decoded value. A command's envelopes hold the data and metadata as every read answers them. A fold hands the decoded state to the next event, and derives the row's columns from it, so a lookup compares what the row answers with.
3. **It refuses what doesn't decode.** A row is a `Defect.Unfoldable`, like anything else a fold fails at: an inline read model fails the append, and an asynchronous one stops at the event. An event with a tag that its tag type doesn't read is a `Defect.Unreadable`, and nothing is appended.

The Pure runner reads the events of a scenario in that form too, so a scenario decides alike on every runner. Every runner compares the events and states of an outcome in it as well, since JSON tells `-0.0` from `0.0`: a command that emits `-0.0` is accepted with it on the Pure runner, and with `0.0` on a store. For the same reason a store hands its backend the arguments of a lookup, and the columns they are compared with, in that form.

For the rows, we chose this over:

- **Storing the row and leaving the failure to its next reader,** as before. It keeps an asynchronous read model going for every other key. But the row is lost either way, nobody learns of it until someone reads it, and the next event for its key stops the read model all the same.
- **Decoding a row only once per batch,** before it is written. A state that is refused after one event may be fine after the next, so whether a fold fails would depend on how its events were batched, and a rebuild could store what an append refuses.

For the order of the keys, we chose this over:

- **The in-memory store ordering the keys on its own.** The two stores would agree, but an append and a rebuild still wouldn't.
- **Storing `json`, which keeps the text as it was written, instead of `jsonb`.** Lookups compare `jsonb`, and an application's own SQL over the views reads it.
- **The order of the alphabet.** Postgres would give the keys back in its own order, so every read would have to order them again.
- **Refusing a schema that reads the order.** Nothing in a schema says that it does.

For the form of a number, the in-memory store on its own and `json` were no better, for the same reasons. We chose it over:

- **Leaving out the zeros at the end as well,** so that each number has one form alone. `1.50` says how exactly an amount was stated, and both stores give it back already.
- **Refusing the numbers Postgres changes.** The JVM itself writes a `Double` with an exponent from ten million on.
- **Keeping the number and only changing its text.** What circe converts a number to depends on what the number was made from as well: `0.00` has two decimal places if it was made from a `BigDecimal`, and none if it was parsed. So the form is made of the numbers that a parser reads from its text.

## Consequences

- **What a fold costs.** Only the first event a batch folds into a row decodes what was stored, and every event after it starts from the state that was read back. So the check costs one more decode per row and batch, not per event. With the ordering, an event folded into a row of three fields took 1.2 µs instead of 1.0, and into a row with a list of a hundred objects 57 µs instead of 40 (Apple M3 Pro). Decoding every row twice took 73 µs for the latter. A rebuild pays the same per event, where reading the event from Postgres takes about 33 µs.
- **A schema that keeps the order of keys keeps this one.** An application whose order means something writes a list. What the initial state of a projection holds is never written, so it stays as it is declared.
- **A new version of a read model whose rows don't read again fails to build,** so the store doesn't start, and the version before it stays. Before, it started and failed at the reads.
- **An erasure that would leave a row unreadable stops the erasure runner,** as any fold that fails in a rebuild does. The key is destroyed by then, but the row keeps the values it held revealed until a new version of the read model builds it again. The store's status shows the runner backing off at that event.
- **An event is checked against the tag types its event type declares its tags with.** No read model is kept by another tag type of the same name, which could refuse such a tag: `EventModel#validate` refuses two of one name with different schemas (ADR 0041).
- **A number comes back as the number it is, not as it was written.** An application for which the sign of a zero or a negative scale means something writes it as a value of its own. A `BigDecimal` that is zero loses its decimal places too, although they are stored, since circe reads every zero without them.
- **A tag keeps the text its tag type printed,** from the event as it was emitted. A tag type that prints a number's form can print `-0.0` for an event that reads `0.0`.
- **On JS, a `Double` has another form:** it prints `1.0` as `1` and `1.0E-4` as `0.0001`. Every store runs on the JVM, but on JS the Pure runner reads such a number with another scale if a `BigDecimal` reads what a `Double` wrote.
- **What the form of numbers costs** is about 0.05 µs per number. A number with an exponent is written out in full, so the largest one a store holds takes 131072 digits, and the JVM about 0.3 s to parse. Reading it from Postgres took that before. Now the in-memory store and an append pay it too.
- On a database whose encoding isn't UTF-8, Postgres counts the bytes of that encoding, so it orders keys beyond ASCII differently.
