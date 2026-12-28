# Membership among plain values is tested once

Amends ADR 0020, by which `Contains` is always two tests on Postgres. Extended by ADR 0061: `ContainsNone` makes the same tests.

On Postgres, `Contains` tested every row twice: `@>`, which the GIN index serves, and then every element for equality, because `@>` also holds for an element that merely contains the argument. Only an object or an array can contain something it isn't equal to. Among plain values the second test never changed the answer, but took most of the time.

Now the schema of the element decides:

| What the elements are | Tests |
|---|---|
| all texts, all numbers or all booleans | `@>` alone |
| anything else, such as objects, arrays, or elements of several types | `@>`, and then each element for equality |

- **The store reads it off the JSON Schema that the element renders to,** and tells the backend with the column: it holds `Backend.Holds.PlainValues` rather than `Document`. The in-memory store compares elements as it did.
- **A type that the schema leaves open counts as anything else.** Any JSON and a union told apart by a tag render without a type. A union with such a branch keeps the second test, whatever its other branches are.
- **A named schema counts as what it is.** JSON Schema refers to it by its name, and the store follows the reference.
- **The JSON Schema is trusted,** as it is for the type of a scalar's column. An object whose schema is overridden to say that it is a text counts as one.

An element that may be `null`, or a text or a number, couldn't merely contain the argument either. It keeps the second test all the same, so the rule stays that of one plain type.

We chose this over asking Postgres for the type of each element, which reads every element again, and over a column of `text[]` or `numeric[]`, which would need a new version of every read model that tests membership.

## Consequences

- Among 10,000 rows of 1,000 texts each on Postgres 18, a lookup that finds 52 of them takes 0.9 ms instead of 12.2 ms.
- The column stays `jsonb` under the same GIN index, and no fingerprint changes, so no read model needs a new version.
