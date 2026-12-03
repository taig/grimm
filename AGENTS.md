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
