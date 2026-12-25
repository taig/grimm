# A store refuses what Postgres can't hold

Extends to every value what ADR 0021 does for date-times, and to every store what ADR 0020 has `Cursor.parse` do. Extended by ADR 0039 to what is too long for an index, which the last consequence leaves open. Extended by ADR 0038: an event that its own schemas don't read again is refused as well. Extended by ADR 0044: so is an event recorded at a time that no store holds. Extended by ADR 0052: so are more texts than a row is found by the beginnings of.

Postgres holds less than an application can hand a store:

- `text` and `jsonb` have no U+0000.
- UTF-8, which the driver sends, can't write half of a surrogate pair, which a string on the JVM and a string in JSON can hold.
- `numeric`, which `jsonb` keeps its numbers in, has up to 131072 digits before the decimal point and 16383 after it, counting the zeros a number is written with.
- A `Double` that isn't finite is written as text, which no `numeric` column takes.

On Postgres each of these failed the statement, or threw inside the driver. The in-memory store took all of them, so a test on it passed on what fails in production.

Now a store refuses them as a defect before its backend sees them, so every store refuses the same:

| Where the value is | What is raised |
|---|---|
| an event's data, metadata or tags | `Defect.Unstorable`, and nothing is appended |
| a row that a read model folds, or a column derived from it | `Defect.Unfoldable`, as for anything else a fold fails at |
| the key a row is fetched by, or a tag a decision reads by | `Defect.Untaggable` |
| a lookup's argument | `Defect.Incomparable` |
| a cursor | nothing: `Cursor.parse` answers `None` |

The rule is written once, as `Storable`. A backend never checks it: the port says that it never receives such a value.

We chose this over:

- **The in-memory store refusing on its own.** The rule would be written per backend, and an application would match a `StatementFailure` on one store and something else on the other.
- **Escaping what Postgres can't hold.** The rows of a read model are there for SQL as well, which would find the escapes, and an escaped text sorts elsewhere than the text it stands for.
- **Answering that nothing is there.** No event carries such a tag, so a fetch could answer the initial state, a decision could read no events, and an equality could match no row. But a range over such a bound has rows to answer with, and Postgres can't be asked for them, so one kind of question would have to fail anyway. One rule for all of them is easier to rely on.

## Consequences

- A personal value is held to the rule as well, although it is stored encrypted, where Postgres would take it. A read model stores it revealed, so it would otherwise be accepted and then stop that read model's runner for good.
- None of these defects quotes the value, which may be personal (ADR 0036). They name the event type, the tag type, the read model and the lookup, and what the value holds.
- An application that takes such text from outside, such as a key from a URL, gets a defect and not an empty answer. To answer with something else, it declares a schema for the tag type that doesn't read such text.
- A page holds up to `Int.MaxValue` rows. The store asks for one row more than the page holds, which overflowed for the largest page: the in-memory store answered no rows, and Postgres failed the statement. That page now asks for every row.
- What Postgres refuses for its size isn't covered: a key or a tag too long for an entry of its index, for one, which depends on how well the text compresses. It still fails as a `StatementFailure`, and only on Postgres.
