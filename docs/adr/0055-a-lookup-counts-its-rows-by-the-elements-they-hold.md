# A lookup counts its rows by the elements they hold

Extends ADR 0011: a lookup has a fourth answer, `counted`, beside `single`, `list` and `paged`. Its kinds stay the same. Extends ADR 0020: a highest value compares as an ordering does. Extends ADR 0022: what a lookup counts by conflicts with a part that reads the same path otherwise. Extends ADR 0032: a backend counts by element as well. Beside ADR 0053, which counts all the rows a lookup matches.

An overview of topics shows how many sessions each one has, and when one of them last changed. Until now, an application read every session for it, or kept a read model per topic, which has to take a session out of a topic again whenever its topics change. Now a lookup answers with it:

```scala
.lookup("perTopic")(session => Equal(session.published, boolean))
.counted(session => Per(session.topics, string).highest(session.changed, instant))

store.lookup(Schedule.perTopic)(true) // Map[String, (count: Long, highest: Option[Instant])]
```

- **It counts by a set.** A row counts once for each element of it, so a count is never higher than the number of rows. A collection that may repeat an element doesn't compile. An element that no matching row holds is missing, and a row without the set, or with an empty one, counts nowhere.
- **Two elements are the same if they are equal as JSON,** as they are for `Contains`. So an element is counted as often as `Contains` finds it. Equal numbers may be written with more or fewer zeros at the end. The answer then holds the form that comes first as text, whichever the store. Elements that differ as JSON and are equal once they are read, such as names that ignore their case, have their counts added up, and the one that comes first as text stands for them.
- **`highest` is left out or given once.** It takes what `Descending` orders by, compares the same way, and is none if no row that holds the element has a value there. Without it, the answer is a `Map[String, Long]`. A date-time comes back as it is compared, to the microsecond and in UTC, and a number without the zeros that end its decimals. A value that isn't a scalar is a `Defect.Unorderable` when the store is opened, as for an ordering.
- **It takes filters only.** An ordering decides nothing here, so it doesn't compile. `Near` is a filter as well, so it is allowed, and only its filter counts.
- **What it counts by is part of the fingerprint.** The set and the highest value are derived columns, which a store writes with every row, so changing them takes a new version of the read model. The fingerprint of every read model without such a lookup stays as it was.
- **No index serves the counting.** Every matching row is read anyway. The filters have the indexes they always have, but the B-tree leaves out the key, which only serves an order.

The `Backend` port has an operation of its own for it, `countPer(id, lookup, arguments)`. On Postgres it is one statement, on the condition that the lookup's own statement would have. It groups each row's elements on their own first, and then all rows by element. An element or a highest value that doesn't read through its schema is a `Defect.UndecodableCount`.

In a scenario, `thenFound(lookup)(arguments, counts)` expects the whole answer. As JSON it is `{"outcome": "countedPer", "lookup": …, "arguments": […], "counts": [{"element": …, "count": 2, "highest": …}]}`.

We chose this over:

- **A count by any collection.** A row whose list repeats an element would count once or twice, and either surprises someone. A set leaves nothing to decide.
- **Counting on the call, as ADR 0053 does.** `store.count` needs nothing but what the lookup has already. Counting by an element needs a column to count by and the schema of its elements, and a store only has the columns that are declared.
- **A lookup kind.** A kind filters or orders rows. This one does neither: it changes what the lookup answers with.
- **More than one value, or a lowest one, a sum or an average.** Nothing needs them yet. Each would be another method beside `highest`.

## Consequences

- It takes longer the more rows match and the more elements they hold. In a trial on Postgres 18 with 14,000 rows that held 84,000 elements, 11,960 of them different, it took 57 ms with a highest value, and 15 ms where the filter left a fifth of the rows. Reading each row's elements without grouping them first took 38 ms, but counts a row twice if its JSON repeats an element, as two forms of one number do.
- The answer holds every element at once. There are no pages of it, so a set of unbounded variety, such as one of identifiers, makes a large map.
- `store.count` takes such a lookup too, and says how many rows match, whatever they hold.
- No state is decoded, so a row whose state doesn't decode is counted.
