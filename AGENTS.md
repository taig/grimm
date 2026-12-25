# Grimm

## Project maturity

Grimm is a highly experimental work in progress and nothing uses it yet. The goal is the best design, not stability.
When implementing shows that a decided design is awkward, overcomplicated or wrong, change the design: break APIs,
reverse a closed ticket, an ADR or a glossary term, and prefer the fundamental fix over a workaround that preserves the
earlier mistake.

Record every reversal where the decision lives: comment on the ticket it amends, update `GLOSSARY.md`, and write a new
ADR that supersedes the old one.

## Coding guidelines

### Whole words

Name every value in whole words that say what it holds: `.tags(event => …)`, `(session, index) =>`,
`case (name, value) =>`, `metadata <- …`, `upcast(version2 => …)`, `FROM event appended`. This covers lambda and method
parameters, pattern and for-comprehension bindings, `val`s, `given`s and SQL aliases, in main code, tests and code
samples in docs alike. A letter or a shortening (`e`, `s`, `p`, `v2`, `tpe`, `meta`, `acc`) makes the reader guess;
when nothing more specific fits, name the value after its type (`event`, `schema`, `string`).

Words that are already words stay as they are: `id`, `json`, `sql`, `uuid`. A value used once and named by its context
may stay `_`. Type parameters (`A`, `N`, `T`), type-level pattern variables and a given named after the effect it
constrains (`using F: Async[F]`, then `F.delay`) follow Scala convention and stay short.

### Vals over defs

Declare what takes no parameters as a `val`, members and locals alike, in main code and tests. An effect is no exception:
an `F[A]` only describes what runs, so one value can run any number of times and reads the clock anew each time. A `val`
is set in the order it is written, so it goes below everything it reads.

It stays a `def` where a `val` would be wrong or wasteful:

- **An abstract member, or one of a trait, an enum or an open class.** A `val` there runs before the subclass or the case
  is initialized, and a `def` can't override it.
- **An extension method,** which can't be a `val`.
- **What has to be new each time,** such as two declarations of the same tag type in a test.
- **What contains itself,** such as a local effect that repeats itself, or a copy of the instance it is a member of.
- **What reads a schema while its model is declared.** A recursive schema may refer to something that isn't set yet.
- **What would often be computed for nothing:** on every event or row that is read, or in a builder that ends in one of
  several results.
