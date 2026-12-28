# A filter that is left out is no part of the lookup

Amends ADR 0019, by which a lookup takes an argument for every filter, and every change to a lookup needs a version bump. Extended by ADR 0052: `StartsWith` can be left out as well, and an argument without a text leaves it out even if it isn't declared optional. Extended by ADR 0061: so does an argument without an element for `ContainsNone`.

A list often comes with choices that a user can make or not: a topic, a day, a room. A lookup needed the argument of every filter, so three such choices took eight lookups, each with an index of its own, or an element "any" in every collection.

Now a filter is declared as one that a caller may leave out: `Contains(session.topics, string).optional`. It takes an option of its argument, and `None` leaves it out. The lookup then answers as if it were declared without that filter:

- **Every row matches,** including one that has no value at the filter's path. An unbounded `Range` isn't the same, as it finds only rows that have a value.
- **A backend gets no argument for the filter.** The Postgres store leaves it out of the statement, so Postgres plans without it. The in-memory store skips it.
- **The order, the pages and their cursors are those of the lookup without it.** A `single` lookup that finds two rows because a filter is left out is `Defect.Ambiguous`, like any other.

`Equal`, `Range`, `Contains` and `Overlaps` can be left out. `Near` can't, which is a compile error: its argument also says what to order by, so without it the lookup would have no order.

**It changes no fingerprint.** What a store keeps for a lookup, its columns and its indexes, is the same either way. So a deploy can make a filter optional, or required again, without a new version of the read model.

As JSON, in a scenario, the argument of such a filter is `{"value": …}`, or `null` if it is left out.

We chose this over:

- **Writing the argument itself, or `null`.** An argument can be written as `null`, too: `Contains(session.topics, string.nullable)` finds the sessions with an unnamed topic. It would be taken for a filter left out.
- **A condition that is always true if there is no argument,** such as `argument IS NULL OR topics @> argument`. It is one statement for every combination, but Postgres would plan worse with a condition that narrows nothing than without it.
- **An index for each combination of filters.** Three filters would take eight, and every append that changes a row pays for all of them, whether a caller ever asks for the combination or not.
- **Making every filter optional.** Most filters are there because the lookup makes no sense without them, such as the conference of a schedule. The type of the arguments should say which ones a caller has to give.

## Consequences

- A lookup's B-tree begins with the columns of its `Equal` filters. If one of those is left out, the index doesn't have the rows in the lookup's order any more, and Postgres sorts what it finds, for each page again. Nor does it hold an ordering over the column of an `Equal` filter (ADR 0051), which decides the order once that filter is left out. The operations guide says what to do about it.
- With every filter left out, a `list` answers with every row of the read model.
- A cursor doesn't say which filters were left out, as it never held a lookup's arguments. A caller continues with the arguments it began with.
- Postgres sees one statement per combination of filters that callers use.
- A read scenario that is kept as JSON has to be written again once a filter it gives an argument for is made optional: `"scala"` becomes `{"value": "scala"}`. Until then it is invalid, not wrong.
