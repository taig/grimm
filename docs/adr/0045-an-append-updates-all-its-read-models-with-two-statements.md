# An append updates all its read models with two statements

Amends ADR 0032, whose transactions read rows, write them and move a checkpoint for one read model at a time. Amended by ADR 0056, under which every append reads the store's tenure first, so the test counts one statement more for each.

An append now folds into all of its inline read models with one read and one write, however many there are. Two operations of `Backend.Transaction` take several read models for that:

- `rows(selections)`: the rows of several read models, each at its own keys, by the read model's id.
- `advance(folded, to)`: writes the rows that several read models folded, keeping the fold-once rule, and moves the checkpoint of every one of them to `to`, unless it is past it already. A read model that folded into no row only has its checkpoint moved.

The fold between the two stays in the store, and rows and checkpoints still move in the append's commit. `write` keeps taking one read model: a rebuild uses it to overwrite rows without moving a checkpoint, and a catch-up after `move` moved its checkpoint.

## Why

An append took three statements per read model: read the rows, write them, move the checkpoint. It sends them while it holds the store-wide lock, so every other append waited for each round trip. In a trial with 0.7 ms per round trip, eight inline read models brought eight callers at once from 355 appends per second down to 23.

## Alternatives

- **Operations for several read models beside those for one.** The first do all the others did, and two ways to read a row could answer differently, as ADR 0035 says of `get`.
- **`write` for several read models, and `advance` as it was, for several checkpoints.** That is a third statement under the lock. An append never does one without the other.
- **Sending one read model's statements while another's are under way.** A transaction has one connection, which runs one statement after the other, so the lock would be held for as many of them as before.

## Consequences

- **On Postgres,** `rows` is one `UNION ALL` with a query per read model that has keys, the one ADR 0035 describes. `advance` is one `UPDATE` of the checkpoints with an upsert per read model that has rows in its `WITH`. These all run on the same snapshot and don't see what the others write. They needn't: each read model's rows are in a table of their own.
- **A read model is given once** to either operation, since two upserts of one row in one statement would leave open which of them counts.
- **The text of the statements depends on which read models have keys to read and rows to write,** so a connection prepares them once for each such combination, rather than once per read model. A return by a member and one through the drop box are two combinations.
- **A test counts the statements** on the store's tables that Postgres executes for an append, with `pg_stat_statements`: one without an inline read model, and three with one as with eight.
