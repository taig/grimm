# A backend reads rows by their keys in one statement

Amends ADR 0032, which leaves `get` on the `Backend` port as it is. Amended by ADR 0045, under which a transaction reads the rows of several read models in one statement, each with a query as described here.

A store answers `getAll(readModel, keys)` with the state at each key, all as of one moment, so the rows of an inline read model that one append changed are read all changed or all unchanged. The `Backend` port reads rows one way for it: `rows(id, keys)`, the rows at those keys, each once, as of one moment. `get` is gone from the port, and the store's own `get` asks for one key. We chose one read over adding a second beside `get`, because the second does all the first did, and two of them could answer differently.

`getAll` fetches by key alone. A read by any other field is a lookup, which is declared, so its columns and indexes exist.

On Postgres, `rows` and a transaction's read of the rows it folds into are the same statement, which takes one `text[]` per key column, however many keys there are. So it never reaches the limit on a statement's parameters, and is never split into chunks, which would each be as of a moment of their own. The rows a store writes go to Postgres as one `jsonb` array of records, and the keys did so too, but Postgres takes every `jsonb` for a hundred records: it read a whole table of 5,000 rows to find one key. It counts the elements of an array, so a single key is found through the primary key, as `get` found it.
