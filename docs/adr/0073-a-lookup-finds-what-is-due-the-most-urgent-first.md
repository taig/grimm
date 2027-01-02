# A lookup finds what is due, the most urgent first

Extends ADR 0011: `Due` joins the closed set of lookup kinds. Extends ADR 0020 and ADR 0051: it is an ordering that
always comes last, and a filter as well. Extends ADR 0032: a backend answers how much is due. Beside ADR 0053, which
counts the rows a lookup matches. Amended by ADR 0068: a job works off the rows of such a lookup, whose type
`Lookup.Due` also says how its read model is delivered. Amended by ADR 0071: a store leaves out the rows that a job
can't start yet as it reads them, as thousands may have failed.

Some rows wait to be worked on: a reminder that goes out at a certain time, a text that has to be translated. Whoever
works on them wants the most urgent one that is due, and to know how long to rest if none is. A lookup could order by a
priority and then by an instant, and a `Range` that ends at the present could leave out what is due later. But the two
knew nothing of each other. Nothing kept an application from ordering by another instant, from forgetting the range, or
from an instant that may be absent, whose rows would never come up. And nothing said when to look again.

Now a lookup is declared as one of what is due. It takes filters and orderings like any other, and then the instant:

```scala
object OpenTranslations extends ReadModel(Translating, open, version = 1, Inline):
  val byUrgency = lookup(open => Descending(open.priority, int)).due(open => open.due)

store.lookup(OpenTranslations.byUrgency)(now, Page(size = 20)) // Paged[(key, state)]
store.backlog(OpenTranslations.byUrgency)(now)                 // Backlog(due, later)
```

- **Rows come by the orderings, then by their instant, the earliest first, then by their key, ascending.** A row whose
  instant is later than the given time is left out. One that is due at exactly that time is found.
- **Nothing comes after the instant.** `due` is how the lookup answers, in the place of `.paged`, so there is no place to
  write a further ordering. Nor does it go beside `Near`, which takes no other ordering.
- **Every row has an instant.** A path to one that may be absent doesn't compile.
- **The time is the last argument,** after those of the filters, and given by the caller. No store reads a clock
  (ADR 0030). A scenario gives a time like any other argument, and its rows don't depend on when it runs.
- **Instants compare to the microsecond,** as date-times do everywhere (ADR 0021).
- **It is a paged lookup.** Pages, cursors, counts, keys and scenarios take it as they are. A cursor holds the instant
  like the value of any ordering. Going on past one with a later time passes over a more urgent row that fell due
  meanwhile, so whoever wants the most urgent row starts from the first page again.
- **Its type is `Lookup.Due`,** so what needs such a lookup can ask for one.

**The backlog** says how many rows are due and since when the first of them is, and how many are due later and when the
next one is. Either half is none if there is no such row, so a number of zero has no instant beside it. It is about the
rows that the lookup's filters match, and read in one statement, so all of it is as of one moment.

On Postgres, the B-tree of such a lookup holds the columns of its other filters, then its orderings, the instant and the
key. The instant isn't among the ranges, although it is compared like one: the rows would come by their instant first,
and every page would have to be sorted. As it is, a page is read from the index in order. Postgres 18 skips from one
value of the orderings to the next, past the rows that are due later. A test holds the plan to this.

We chose this over:

- **A part like any other,** `lookup(open => (Descending(open.priority, int), Due(open.due))).paged`. An ordering after
  it would need a check of its own, and so would a second one and an answer that isn't pages. What takes such a lookup
  only would have to find the part in the type.
- **Two kinds, a range that is open below and an ordering,** which is what an application could write before. Both have to
  name the same path, and nothing can be said of what is due later.
- **An operation each for the next instant, the counts and the oldest one.** They could be as of different moments, and
  then contradict each other.
- **The next instant only if nothing is due.** It costs nothing beside the counts, and whoever works on the last row that
  is due wants to know it as well.
- **A lookup that is given keys to leave out,** for the rows that are being worked on. A caller that knows how many they
  are reads a page that has room for them, or goes on past its cursor.

## Consequences

- With 14,000 rows of four priorities on Postgres 18, of which 7,000 were due, a page of 20 rows took 5 to 9 ms with its
  way to the database and back, and the backlog 5 ms. With 500,000 rows, of which 250,000 were due, it was 4 ms and
  81 ms.
- The backlog goes through every row that the filters match, whether it is due or not.
- Skipping pays off while the orderings have few distinct values. With 500,000 rows of 250,000 priorities, of which 100
  were due, a page of 20 rows took 25 ms, and all 100 of them 218 ms.
- Texts are ordered by their first 128 characters in the index (ADR 0039), so behind an ordering by a text, Postgres
  still sorts the rows that agree in those.
- The instant stands in the read model. A row that should be due at another time needs an event that says so.
- No scenario expects a backlog. It follows from the rows, which a scenario finds and counts.
- A read model that doesn't use it keeps its fingerprint. Adding such a lookup takes a new version, like any other.
