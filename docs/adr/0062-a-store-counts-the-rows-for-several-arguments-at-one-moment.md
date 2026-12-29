# A store counts the rows for several arguments at one moment

Amends ADR 0053: the `Backend` port's `count` takes the arguments of several counts. Extends ADR 0050: each of them may leave out filters of its own.

A page of conferences shows how many sessions each one has. Until now, an application asked `store.count` once for each conference. Every one of these was a statement and a moment of its own, so the numbers of one page could contradict each other, and most of the time went into sending statements. Now a store answers all of them together:

```scala
store.countAll(Schedule.byConference)(List(devconf, scalaDays)) // Map[Conference, Long]
```

- **Each count is the one that `store.count` gives** for the same argument, for every lookup and whatever it answers with. An argument that matches no row has a count of zero, and one that is given twice has one entry.
- **All of them are as of one moment,** however many there are. If one command moves a session from one conference to another, it is counted at exactly one of them.
- **Each argument leaves out filters of its own.**
- **An argument that no two stores compare alike fails the whole read,** as a `Defect.Incomparable`, as a key does for `getAll`.
- **Nothing is declared,** as for a single count.

It is to `count` what `getAll` is to `get`, in its name and in what it promises. The `Backend` port has one operation for both, for the reason ADR 0035 gives for rows: two of them could answer differently.

On Postgres it is one statement, which takes one `jsonb`, however many arguments there are. It counts the rows for each of its elements in a subquery. Arguments that leave out different filters need different conditions, so each combination is a query of its own, joined by `UNION ALL`. An argument that is alone in its query is given on its own, and not in an array of one. Postgres plans for any array as if it held a hundred unknown elements. It would then use an index even for an argument that nearly every row matches, and take 40 to 50 % longer.

The counts come back as one array in one row. With thousands of them, the driver would otherwise spend far more on the rows than on the numbers in them. For the same reason, the filters that are left out are only sent as `null` where one that is given follows them, and what the lookup's declaration says about its arguments is worked out once and not for each of them.

We chose this over:

- **A lookup that is `counted` by the element** (ADR 0055), which has all numbers in one answer. It counts every element that any matching row holds. That is far more than a page needs, and it only counts by a set in the state.
- **A lookup kind that takes several values,** such as "one of these". It finds the rows of all of them together, and doesn't say which of them a row was found by.
- **Several counts within one transaction.** They would be as of one moment, but still a statement each.
- **Only the elements that at least so many rows hold,** for a lookup that is `counted` by the element. Postgres has to count all of them to know which these are: for 11,000 elements it took 32 ms, and for the 970 of them that five or more rows hold 29 ms.

## Consequences

- In a trial with 14,000 rows on Postgres 18, 60 counts took 0.16 ms in one statement and 4.1 ms one after the other. With ten callers at once, it was 0.5 ms and 7.6 ms. 2,200 counts took 4 ms, and 11,000 took 19 ms.
- It takes longer the more arguments there are, and the more rows each of them matches. Every argument is counted on its own, so an argument that no index serves reads the whole table, once for each.
