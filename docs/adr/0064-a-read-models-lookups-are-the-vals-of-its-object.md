# A read model's lookups are the vals of its object

Amends ADR 0019: a lookup is declared as a `val` of its read model's object and named after it, `val bySlug =
lookup(state => Equal(state.slug, Slug.schema)).single`, instead of `.lookup("bySlug")(…)` on a read model value. Amends
ADR 0015: Scala itself keeps a read model's lookup names distinct and apart from its members. Amended by ADR 0068: a job
refers to a read model too, through its lookup, which it takes by name.

Each `.lookup(…)` returned a read model whose type held every lookup declared before it, and a lookup was selected from
that type through `Selectable`. The compiler worked through these types again at every use of a lookup: proving that
one belongs to a store's event model took up to 1.2 s per call, and compiling three test files took 13 of the 20 minutes
CI spent on the JVM tests. A prototype (branch `prototype/nominal-read-models`) type checked the 42 lookup calls of the
agreement suite in 108 s with the builder, in 80 s with a proof by macro, and in 0.4 s with read models declared as
objects, with the proof unchanged.

So a read model with lookups is an object, `object Directory extends ReadModel(Listing, listing, version = 1, Inline)`,
and each of its lookups is a `val` in it, named after the `val`. Its type holds no lookup, so it stays as small however
many it declares, and selecting one is an ordinary member selection. A read model without lookups is still a value,
`readModel(…)`. We chose this over a cheaper proof, which left over 70% of the time, because touching the accumulated
types at all was what took the time. We chose the `val`'s name over a name written as text,
`val bySlug = lookup("bySlug")(…)`, because Scala then keeps the names distinct and apart from a read model's members,
where text would need the name in the lookup's type and a check where the model is declared, and because a name written
twice can disagree with itself.

## Consequences

- Renaming a lookup's `val` renames the lookup, which changes the read model's fingerprint (ADR 0018). A store then
  refuses to start until the version is bumped, as it does for any other change to a lookup.
- A lookup can be declared only as a `val` of a read model's object, never as a `def`, a `lazy val`, a local `val` or a
  member of a read model that isn't an object, because its name and its read model come from there. Anything else
  doesn't compile.
- A lookup is declared by its answer, `.single`, `.list`, `.paged` or `.counted(…)`, and that is where its name is taken
  and its place checked, by Grimm's one macro. A lookup without an answer isn't one yet, so a read model doesn't know it.
- Scala lets a `val` overload a few members that every read model has, such as `eq` or `equals`, so the same macro
  refuses a lookup named like any of them.
- One `val` can still hold two lookups, such as a tuple of them. They have one name, which `EventModel#validate` refuses.
- A read model knows its lookups once its object is initialized, in the order they are declared.
- A read model's object needs its projection, so if one object holds the projection, the read model's object and the
  event model of both, neither may need the other while it is initialized. Otherwise, touching the read model first
  leaves a `null` in the event model, and two threads that touch one object each wait for each other for good. So an
  event model takes its read models by name and reads them when they are first asked for. No other declaration refers to
  a read model. An application's own `val`s can still bring the cycle back, such as a tuple of read models or a scenario
  of one in the object that holds the projection.
- A read model with lookups can't be made by a function. One without lookups can, as the test of a hundred of each
  declaration does.
- The proof that a lookup belongs to a store's event model stays a match type: over a read model's type alone it is
  cheap.
