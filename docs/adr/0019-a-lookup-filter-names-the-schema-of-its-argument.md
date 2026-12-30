# A lookup filter names the schema of its argument

Amended by ADR 0020: a column of a scalar has that scalar's SQL type rather than `jsonb`, and a list answers in its ordering's order before its keys'. Amended by ADR 0022: two parts over one path also conflict if they read it as different values, a point or a span besides a value, or a span from different paths within it. Amended by ADR 0027: names are checked across every read model of the schema, and against Grimm's own `grimm_` prefix. Amended by ADR 0028: that prefix is gone, and no name is refused for a prefix. Amended by ADR 0050: a filter can be declared so that a caller may leave it out, and doing so needs no version bump, unlike any other change to a lookup. Amended by ADR 0064: a lookup is a `val` of its read model's object and named after it, `val bySlug = lookup(state => Equal(state.slug, Slug.schema)).single`.

Implements lookups (#65) for the closed set of ADR 0011, amending the spec's `.lookup("bySlug")(Equal(_.slug))` (#54) to `.lookup("bySlug")(s => Equal(s.slug, Slug.schema))`.

A lookup's filters compare the value at a path into the state with an argument, and both cross the backend as JSON: the store writes each derived column with the row, and sends the arguments as one JSON array. So each filter needs the schema of the value at its path, and declares it. We chose this over deriving that schema from the state's, because an otter record converts to a case class through functions, so its fields can't be matched to the Scala field names a path selects. We also rejected reading the column out of the state's JSON by the path's names, which silently finds nothing wherever a JSON name differs from the Scala one, and a structural encoding without a schema, which would write values differently from everything else Grimm stores.

## Consequences

- The value at the path, not the state's JSON, is what a column holds, so a later kind over a `Personal` value can write `NULL` for a shredded one.
- Two filters over one path share one column. Acquiring a store refuses them if their schemas render differently, since one of them would never match, and it refuses a read model whose column or index names collide or exceed Postgres's 63 bytes. Both checks run before any backend, so the in-memory store refuses exactly what Postgres would.
- The fingerprint covers each lookup (name, answer, filters) and each column (path and rendered schema), so changing a lookup or a filter's schema needs a version bump.
- A path selects through an `Option` with an explicit `present` (`s.slot.present.start`). An implicit conversion would read better, but Scala doesn't try one on a `Selectable`, and a match type on the path's type gets stuck on opaque types such as named tuples and the application's identifiers.
- A list answers in the order of the rows' keys, compared code point by code point: `COLLATE "C"` in Postgres, and the same order in memory.
