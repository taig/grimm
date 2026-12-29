# A store counts the rows any lookup matches

Extends ADR 0020: a page says whether another one follows, and a count says how many rows there are. Extends ADR 0032: a backend counts as well. Amended by ADR 0062, under which the port counts for several arguments at once. Beside ADR 0055, under which a lookup is declared to count its rows by the elements they hold, and ADR 0063, under which a store answers with the keys of the rows.

Whoever wanted to know how many rows a lookup matches had to read all of them, or keep a read model that counts. Now a store says so for every lookup, with the arguments it takes:

```scala
store.count(Schedule.byConference)(conference) // Long
```

- **The filters decide, and nothing else does.** The count is the number of rows the lookup finds with the same arguments, whether it answers with one row, with every row or with pages of them. Its orderings only decide where a row comes, and one without a value to order by comes last, but it comes, so it counts. A filter that is left out narrows nothing here either (ADR 0050).
- **Two rows of a `single` lookup are two.** Finding them is still a `Defect.Ambiguous`, since the lookup can't say which one is meant. A count can, and shows how many there are.
- **An argument is refused as the lookup refuses it,** as a `Defect.Incomparable`.
- **Nothing is declared.** A count uses the columns and indexes that the lookup's filters have already, so it changes no fingerprint and needs no new version of a read model.

The `Backend` port has an operation of its own for it, `count(id, lookup, arguments)`. On Postgres it is a `SELECT count(*)` on the condition that the lookup's own statement has, which is written once for both.

In a scenario, `thenCounted(lookup)(arguments, count)` expects a count. As JSON it is `{"outcome": "counted", "lookup": …, "arguments": […], "count": 2}`.

We chose this over:

- **A total on every page.** A page reads as many rows as it holds, and one more. A total reads every row that matches, for each page again, although most callers show it once or not at all. Whoever wants both asks for both.
- **A lookup that is declared to answer with a count.** Every lookup that is listed and counted would be declared twice, with the same filters, and adding the second one would take a new version of the read model.
- **Counting what `lookup` answers with.** It takes no operation on the port, but sends every row to the application and decodes it, to throw it away.

## Consequences

- A count takes longer the more rows match. In a trial with 14,000 rows on Postgres 18, counting 12,000 of them took 5.8 ms. For a number that is shown all the time over far more rows, a read model that counts as it folds is still the better choice.
- A count and a page are two reads, each as of a moment of its own. What is folded between them can make them differ.
- No row is decoded, so a row whose state doesn't decode is counted, although every lookup that finds it fails.
