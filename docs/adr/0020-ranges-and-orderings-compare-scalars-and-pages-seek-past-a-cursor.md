# Ranges and orderings compare scalars, and pages seek past a cursor

Amends ADR 0019.

Implements orderings and paging (#66) for the closed set of ADR 0011, amending how #65 stored derived columns: every column was `jsonb`, and now a column whose schema writes a scalar has that scalar's SQL type. Every part, filter or ordering, names its schema as ADR 0019 has filters do, and a list answers in its ordering's order, then its keys', where ADR 0019 had it answer by its keys alone.

A derived column's type follows the schema of the part that reads its path. If the schema renders to JSON Schema as one type with an order, the column is `text COLLATE "C"`, `numeric` or `boolean` in Postgres, and anything else stays `jsonb`. `Range`, `Ascending` and `Descending` compare these scalars: text code point by code point, numbers by value, `false` before `true`, the same order the in-memory store implements. A store refuses at acquire, as `Defect.Unorderable`, a range or ordering over a column of any other values. We chose this over comparing `jsonb` values, because Postgres compares `jsonb` strings in the database's default collation, which an in-memory store can't know, and over a typed expression on `jsonb` per lookup, which wouldn't give the view typed columns for edge SQL.

A paged lookup answers `store.lookup(lookup)(arguments, Page(size, after))` with `Paged(rows, next)`. The `Cursor` holds the ordering's value at the page's last row, a scalar or none, and that row's key, and it prints as dot-separated base64url parts that `Cursor.parse` reads back. The store builds the cursor from the decoded state of the last row, never the backend, so both stores hand out the same cursors. It asks for one more row than the page holds, so `next` is absent exactly on the last page. Backends seek past the cursor in the lookup's order: the ordering's value with nulls last in both directions, then the key in the ordering's direction.

## Consequences

- `Range` takes `Bounds(lower, upper)`, each an optional `Bound(value, inclusive)`, so half-open and closed ranges are both one argument. `Contains` reads a collection and matches an element equal to its argument. In Postgres it is `@>` for the GIN index plus an exact element test, because `@>` also holds for an element that merely contains the argument.
- Each lookup gets one index per method: a B-tree over equality, range, ordering (in its direction, nulls last) and key columns, unless it only tests membership, and a GIN over its membership columns joined by its scalar equality columns through `btree_gin`. A `jsonb` equality column has no GIN operator class for `=`, so it stays out of the GIN. The extension is created only when such an index needs it, under an advisory lock shared by every schema of the database.
- No kind of this ticket needs GiST, so there is no GiST index and no `btree_gist` yet: they come with `Near` and `Overlaps`, which the spec's "equality columns join GiST/GIN" anticipates.
- The store refuses, as `Defect.ForeignCursor`, a cursor whose key has another number of values than the read model's keys, or whose ordering's value the lookup's ordering can't hold, since each backend would seek past it differently. A cursor of another lookup that fits passes, and pages from wherever it points.
- A value written as text orders as text. An `Instant` written as ISO-8601 with a varying number of fraction digits doesn't sort chronologically, although both stores agree on the order. Chronological orderings over date-times need their own scalar.
- A lookup can't read the state's root path, because its column would have an empty name. Both stores refuse it as `Defect.Unnameable`.
- An ordering takes no argument. A lookup's arguments are its filters' in part order, `()` without a filter. A second ordering is a compile error.
- Read scenarios compare an ordered lookup's states in order and a paged one's as every page in turn, read a row at a time so every cursor is followed.
