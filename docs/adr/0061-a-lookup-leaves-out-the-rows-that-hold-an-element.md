# A lookup leaves out the rows that hold an element

Extends ADR 0011: `ContainsNone` joins the closed set of lookup kinds. Extends ADR 0020: it is the one kind that no index serves. Extends ADR 0050: it can be left out like most filters, and an argument without an element leaves it out as well.

Every kind says what a row must have, and none what it must not. Whoever wanted the stops nearest to this one, but none that its own lines serve, had to read more stops than were asked for and drop some of them. How many more is a guess, so a page comes back short, and the next one can't start where it ended, as a cursor stands at the end of a page that a store read.

`ContainsNone` reads a collection, as `Contains` does, and takes a list of elements. A row matches if its collection holds none of them:

```scala
.lookup("nearOthers")(stop => (Near(stop.place), ContainsNone(stop.lines, string)))
.paged

store.lookup(Served.nearOthers)((circle, List("red", "blue")), Page(size = 20))
```

- **Elements are the same if they are equal as JSON,** as they are for `Contains`. For any one element, each row is found by exactly one of the two.
- **A row without a value at the path matches, whatever the argument.** Every other kind passes such a row over, since a value that isn't there is no value that was asked for. This one asks for what isn't there, and a row without a collection holds no element, as one with an empty collection does. A stop whose lines aren't known isn't known to be on this one's, so it is left in. Whoever wants only the rows with a collection adds a filter for that.
- **An argument without an element narrows nothing.** No row holds an element of an empty list. The store hands it to a backend as a filter that is left out (ADR 0050), so Postgres plans without it. `.optional` therefore adds nothing that an empty list doesn't say. It is offered all the same, as for `StartsWith`, so a caller with a choice to make can treat every filter alike.
- **It goes beside every other part, over the same path as well.** `Contains(stop.lines, string)` and `ContainsNone(stop.lines, string)` find the stops of one line that no other given line serves. They share one derived column, as two `Contains` do, and conflict with `StartsWith` over it, as `Contains` does.

**No index serves it,** and a store makes none for it. An index finds the rows that hold an element, and what is asked for is all the others, usually most of the read model. So it is tested on the rows that another filter or the lookup's order finds. It takes no room and costs no append anything beyond its column.

**On Postgres,** each element that a row holds is looked up in the argument, with the test that `Contains` makes: `@>` alone among plain values, and then equality among anything else (ADR 0054). `NULL` has no elements, so a row without a value matches.

We chose this over:

- **Looking up each given element in the row,** which is the opposite of `Contains` to the word. It takes less time for a single given element, but grows with every further one. The lookup of the 359 rows within a circle took 1.8 ms with one element and 8.6 ms with 1,000. The other way round, it took 2.1 ms with either. A list of what to leave out may be long, and a row's collection hardly ever is.
- **Turning any filter around,** such as `Contains(…).negated`. What a row without a value does would have to be decided for each kind, and its argument would still be a single element, so leaving out several takes a filter for each.
- **Passing over a row without a value,** as every other kind does. A row would be missing although it holds nothing that was to be left out, and it would come back with an empty argument, so leaving out less would find more than what was left out.

## Consequences

- With 24,000 rows of one to five texts on Postgres 18, the nearest 21 of the 359 rows within a circle took 2.1 ms instead of 1.6 ms. The first 21 in the lookup's order took less than 0.1 ms while few rows were left out, as Postgres walks the B-tree and skips them, and 38 ms once all of them were.
- A lookup with nothing but this filter reads every row of the read model and sorts them by their keys, for each page again: 25 ms for those 24,000 rows, where it is 2.6 ms without the filter. Counting its rows takes as long.
- The time grows with the elements that a row holds. Rows of 1,000 texts took 0.2 ms each.
- A lookup reads collections only, so a row is left out by its own identifier only if its state holds that in a collection.
- A read model that doesn't use it keeps its fingerprint. Adding it to a lookup takes a new version, like any other filter.
