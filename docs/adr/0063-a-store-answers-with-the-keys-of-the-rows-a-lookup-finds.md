# A store answers with the keys of the rows a lookup finds

Extends ADR 0032: a backend answers with keys as well. Beside ADR 0053, which counts the rows a lookup matches.

An overview puts conferences in the order of how many sessions each one has. That number is in no row of a conference, so no lookup orders by it: the sessions say which conference they belong to. An application has to know all the conferences that match before it can count for each of them and tell which come first. Until now, it read every row for that, state and all, and threw most of them away. Now a store answers with the keys alone:

```scala
store.lookupKeys(Conferences.byCity)(city) // List[ConferenceId]
```

- **They are the keys of the rows that the lookup finds** with the same arguments, in the same order. Whoever sorts them by something else can keep the lookup's order among those that tie.
- **All of them,** whether the lookup answers with one row, every row, pages of them or counts, as for `store.count`. Two rows of a `single` lookup are two keys. A `counted` lookup has no order, so its keys come in their own.
- **No state is read,** so a row whose state doesn't decode has its key among them, although every lookup that finds it fails.
- **An argument is refused as the lookup refuses it,** as a `Defect.Incomparable`.
- **Nothing is declared.** It uses the columns and indexes that the lookup has already.

Google's Datastore calls this a keys-only query, and has it for the same reason.

The `Backend` port has an operation of its own for it, `keys(id, lookup, arguments)`. On Postgres it is the lookup's own statement without the state, whose condition and order are written once for both. The keys come back as one array in one row, as the counts of ADR 0062 do: the driver would spend far more on a row for each than on the key in it.

A scenario has no outcome for it. `thenFound` expects the rows in their order, and with them their keys.

We chose this over:

- **Pages of keys.** A page needs a cursor, which holds what its last row is ordered by, and that would have to be read beside the key. Whoever pages through rows wants the rows. The keys are for a caller who needs all of them to tell which rows to read.
- **A part of the state, chosen on the call.** Decoding a part takes a schema of its own, and Postgres still has to read the whole state from the disk to take the part out of it. A caller who needs more than the key keeps a read model with less in it.
- **An ordering by what another read model counts.** It ties two read models together that are folded, built and replaced on their own.

## Consequences

- In a trial on Postgres 18, the keys of 2,200 rows took 1.7 ms, and those of 11,000 rows 12 ms.
- The answer holds every key at once, so it grows with the rows that match.
- The keys and the rows read by them are two moments. What is folded between them can take a row out of what the lookup finds, or change it.
