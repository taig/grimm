# Sample sketch: Grimm v0 after the simplification review

Throwaway. These files don't compile and aren't part of the build. They show the conference sample written against
the API as it stands after the review of the v0 spec (taig/grimm#27) and the owner's answers to Q1–Q4. The point is
something concrete to read, question and challenge before the tickets are rewritten.

Read in order:

0. `0-ids.scala` — identifiers as opaque types, in a file of their own
1. `1-events.scala` — tag types, data subjects, events, one schema evolution
2. `2-decisions.scala` — constraints, projections, decision models, commands
3. `3-reads-and-reactions.scala` — read models, ports, automations, the `EventModel` value
4. `4-app.scala` — acquiring the store, request handlers, runners
5. `5-tests.scala` — scenarios and the one suite that runs them on the pure interpreter, in memory and on Postgres

Markers in the code: ✂️ differs from the spec, ❓ open point, ⚠️ problem found while writing the sketch.

## What changed from the spec

- Decided: spatz/api's must-haves define the scope (Q1). Lookup kinds are a closed set shipped by Grimm (Q2). No export
  graph (Q3). No mixed-version operation: one current version per read model (Q4).
- Cut or deferred: relays and integration events, otel4s and `TraceContext`, copy-and-transform and retired types,
  `Lift`, `nextFree`, automation fingerprints, per-runner leases (one runner lock), LISTEN/NOTIFY, PgBouncer and
  `compatible_from`, JS builds of the effectful modules.
- New: one `EventModel` value read by every interpreter, plus `validate` for the checks types can't express (see G);
  `store.settle(…)` for tests.
- Correctness fixes (not visible in user code): each event is folded into a row at most once; rebuilds run outside
  the store-wide lock; the key store's tombstone replaces the erasure guard; constraints use set semantics with one
  final check; every runner registers when the store is acquired; envelopes carry the stored tags.

## Problems found while writing, now decided

- **A. Tags are not secret.** A tag is a namespace plus an identifier and is stored in clear. Building the event set
  refuses a tag selector whose path goes into a `Personal` value.
- **B. A handler may take the key it folds for.** `.on(e)((state, event) => …)` or `.on(e)((state, event, key) => …)`.
  Needed when an event carries several values of the projection's kept-by tag type (a rename across slug bases).
- **C. Release by holder.** `.releasedBy(event)(holder = path)` releases every value that holder holds; the guard
  finds those claims through the holder's tag. The releasing event only has to carry the holder's tag. Erasure can now
  release identities, chairs and administrator rights without carrying their values.

## Open points, now decided

- **D. Supplied values stay.** `.supplies((now = now, id = fresh(…)))` as in the spec. New: when an automation issues
  a command, `fresh` ids are derived from the triggering event's id, so a redelivered event mints the same ids.
- **E. Inline models are sugar.** `.reads(i => (…))` on a command or automation declares a model named after it.
  Named `decisionModel`s stay for sharing, and so does nesting.
- **F. Projection and decision model stay two concepts.**
- **G. Illegal states don't compile wherever the types know them.** `store.execute` compiles only for commands of the
  model (`Store[Task, conference.type]`), `await` only for async read models, `runners(…)` only with every port bound,
  names unique per kind (literal types, as `Events` already does), versions contiguous (literal ints), and a tag can't
  select a `Personal` value (its type doesn't match). Only what lives in values, not types, goes to `validate`: names
  of models reached through nesting, constraint paths matching tag selectors, personal values naming a carried subject.
  Every scenario suite calls `validate`, so such a mistake fails the first test run. This reverses the review's
  proposal to move global checks to run time.
- **H. A state schema only on read models.**
- **I. "Holder" stays.** It carries the re-claim exemption, create-or-find and release by holder.
