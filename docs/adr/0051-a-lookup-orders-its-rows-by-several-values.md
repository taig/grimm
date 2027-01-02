# A lookup orders its rows by several values

Amends ADR 0020, by which a lookup has at most one ordering and a cursor holds one value, and ADR 0022, by which `Near` takes no other ordering because no ordering does. Extends ADR 0039 to an index over several orderings. Extended by ADR 0073: a lookup of what is due ends with an ordering by its instant, which nothing but the key comes after.

A lookup took one ordering, and the key decided between the rows that tie in it. Whoever wanted sessions by their rating and then by their title had to work both into one value of the state, which can't be done for a rating that descends and a title that ascends. Now a lookup takes as many orderings as wanted, written among its filters:

```scala
.lookup("byTopic")(session => (
  Contains(session.topics, string),
  Descending(session.rating, int),
  Ascending(session.title, string)
))
.paged
```

- **They apply in the order they are written.** Each is ascending or descending by itself, and decides only between the rows that tie in those before it.
- **A row without a value comes last in that ordering,** whichever its direction. Such rows tie, so the next ordering decides between them.
- **The key decides last, in the direction of the last ordering.** With one ordering that is what it was, and a lookup that is turned around as a whole answers with its rows turned around, but for those without a value.

**`Near` takes no other ordering,** which stays a compile error with a message of its own. It orders by the distance from its argument. Two rows are hardly ever equally far away, so an ordering after it would look as if it did something and decide nothing, and one before it would leave the nearest rows anywhere.

**A cursor holds a value per ordering,** or that the row has none, and then the key. Each part of a printed cursor says what it is, so the number of values can't be mistaken: a store refuses a cursor that holds another number of them than the lookup has orderings, as a `Defect.ForeignCursor`.

**On Postgres,** the condition that a row comes past a cursor is nested, an ordering at a time: the row comes past the cursor's value, or has none, or ties with it and comes past the cursor in what decides next. The index of a lookup holds its orderings after its filters, each in its own direction, and then the key: as many of them as fit an entry (ADR 0039), and no more than the 32 columns that Postgres lets an index have. An ordering over a column that a filter compares for equality, or that an ordering before it has, decides nothing, so it takes no room there. The `ORDER BY` always names all of them, so what the index leaves out is sorted.

We chose this over:

- **An ordering of its own that takes a list,** such as `Sorted(Descending(…), Ascending(…))`. It says what the order of the parts says already, and a lookup would have two ways to declare one ordering.
- **Comparing rows as SQL does,** `(rating, title, key) > (…)`. It takes one direction for all of its columns, and a `NULL` in it matches nothing.
- **The key always ascending.** Every lookup with one descending ordering would answer in another order than it did, and its index would no longer give all of its order when read backwards.

## Consequences

- With 14,000 rows on Postgres 18, of which 12,000 match a filter, the first 21 took 2.6 ms with two orderings, and 21 after the 5,000th took 5.9 ms. With three orderings and no filter it was 1.6 ms and 3.7 ms. A later page takes longer, since Postgres reads the index from its start and skips what comes before the cursor.
- An index holds a text by its first 128 characters, so it gives no order past an ordering over text: Postgres sorts the rows that agree in it. A lookup that orders by a number and then by a text is served better than one that starts with the text.
- A read model whose lookups have at most one ordering keeps its fingerprint, and so its rows. The orderings after the first are part of the fingerprint, with their order and their directions.
- A cursor that was printed before this change is no cursor anymore. Most don't read, but one whose key starts with a `k` can be taken for a cursor at another row. Nothing uses Grimm yet, so the new form isn't told apart from the old one.
