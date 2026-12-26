# A history is imported into a store that was never opened

Extends ADR 0037 to the time an event was recorded. Extended by ADR 0048: an import records what its events are tagged by, which the store opened on it is held to. Amends ADR 0032: an appending transaction reads the registry, too. Amends ADR 0030 and ADR 0038, by which the time an event was recorded always comes from the store's clock: an imported event brings its own. Amended by ADR 0056: a start waits for an import before it takes the store over, and a store that has a tenure was opened before, whatever its registry holds. Amended by ADR 0057: a read model version that a start left half built doesn't mean that the store was opened. Amended by ADR 0059: an import into tables of an older release of Grimm migrates them first, unless the store was opened.

An application that moves onto Grimm has a history already, in tables of its own. It brings that history over as events, each with the date it really happened on, and nothing may react to it: the mails were sent years ago. `Import(model, backend, since)(history)` takes it in, as a stream of batches of events that each bring their own time and metadata.

**It is no part of an open store.** `Import` stands beside `Store`, and refuses a store that holds events or was opened before as a `Defect.Unimportable`. Opening a store is what registers read models, the erasure runner and automations. Until then nothing is there that could react, so the rule that nothing reacts needs no exception anywhere. The first version that opens the store does what every deploy does: it builds its read models from the events and registers its automations at the head, which is after the history. In an open store, each of these would need one:

- An automation reacts to whatever comes after its checkpoint, so it would have to tell an imported event from any other, and so would every automation declared later.
- An inline read model would fold the history inside the import, event by event, while commands wait for the store-wide lock.
- An event of 2019 would come after one of today. In a history that is imported first, the positions are the order the application gives its past, and everything after them happened while Grimm recorded it.

**It is one commit.** All batches go into one transaction of the backend, which holds the store-wide lock throughout, so an import that fails leaves no event behind, and is run again. A batch is only what one statement inserts and what has to be in memory at once.

**A store that is opened meanwhile waits.** An import reads the registry in its transaction, and the registry stays as it is until that ends: in memory, whatever changes it takes the store-wide lock, and Postgres locks the `checkpoint` table against writes. A store that is opened during an import waits as it registers its first read model or its erasure runner, and then finds the whole history. For that, opening a store reads the head after it registered a read model, and not before. Otherwise it would build the read model up to a head from before the import, and the next append would move an inline one's checkpoint past a history it never folded.

**An event brings its time, and the import checks it.** Until now, a store took the time from its clock, so nothing checked it. Old tables hold dates that stand for no date, such as `1970-01-01` for an empty one or `9999-12-31` for one that never comes, and an event can't be corrected once it is imported. So an import is told how far back its history goes, as `since`, and an event recorded before that, or after the moment it is imported, is a `Defect.Untimely` that fails the import. `since` has no default: only the application knows when its history began, and any date Grimm picked would be wrong for some of them.

Beneath that, a time before the year 1 or after the year 9999, the range that ADR 0021 gives date-times, failed the statement on Postgres and was taken in memory. Now an event with such a time is a `Defect.Unstorable` on every store, whatever appends it.

We chose this over:

- **Making `Store#seed` public with a time.** Tests seed an open store and rely on its read models and automations following. That is the opposite of what an import needs.
- **Committing every batch.** A failed import would leave half a history, which looks like a whole one. The store would have to keep a mark that an import is unfinished, refuse to open while it is there, and have the operator drop what was left. ADR 0007 planned that for copy-and-transform, with `load` and `finish`. Going on from where an import failed would need the application to know which of its rows were in, and we would have to trust it.
- **Leaving implausible times to the application.** It maps the old rows, so it could check them there. That is easily forgotten, and nobody would notice before the store has events of its own, when the import can't be repeated.
- **Executing commands for the past.** Commands decide by the rules of today, and a history that broke one of them happened all the same. For the same reason, no constraint is checked.

## Consequences

- An imported history may break a constraint. The guard reads the holders as they are, so a later command is judged by what the history left behind.
- An import on Postgres is one long transaction. While it runs, Postgres can't vacuum rows that died since it began, anywhere in that database. 200,000 small events took 8 seconds on a development machine, with a flat heap.
- A store that waits for an import opens once it ends, even if it failed. It is then an empty store that was opened, which takes no import any more, so its schema has to be dropped before the next one. Nothing in the store tells a node that an import was meant to come first, so the operator starts the nodes only once it succeeded.
- The key store isn't part of the transaction. The keys that a failed import created stay, and the next one uses them.
- A second import is refused, since the store holds events. A history that turns out wrong is thrown away with the schema and imported again, which is only possible until the store has events of its own.
- An erasure event in the history erases its subjects once the runners run. Until the erasure runner has passed the history, `status` shows its oldest pending event as waiting since the day that event happened.
- A test that imports under a test clock has to set it: such clocks start in 1970, where every real date is in the future.
- An imported event gets a new id, whose time is that of the import. Ids only sort roughly by creation, and nothing relies on it.
