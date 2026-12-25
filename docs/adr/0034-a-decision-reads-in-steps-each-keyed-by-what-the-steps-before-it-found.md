# A decision reads in steps, each keyed by what the steps before it found

Amends ADR 0008, under which everything a decision model reads is keyed by its parameters, and everything a command's or an automation's inline model reads by the input or the triggering event's data. Amends #59, which lets a nested model's parameter be bound to one of the same cardinality only. Builds on the rounds of ADR 0016, which read a value's holders the same way. Amended by ADR 0049: the last attempt of a command appends without a condition, because it holds the store-wide lock while it reads every step.

A command names a member, the member's events name their clubs, and each club's events name its shelf. Without steps, the input has to carry the clubs and the shelves, and the decision has to check what the caller claims, or a projection has to be kept by a tag its events don't carry. So a decision model reads in one or more steps:

```scala
command("Quit", input = …)
  .reads(input => (member = Belongings.of(input.member)))
  .thenReads(state => (clubs = Rosters.of(state.member.clubs)))
  .thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf)))
```

An automation needs read steps even more, because an input can be made to carry more, while an event says what it says. When a card is ready, the event names a membership, the membership names its member, unless it ended, and only the member has the phone number that the port's request needs:

```scala
automation("AnnounceCard")
  .triggeredBy(cardPrinted)
  .reads(event => (membership = Enrolments.of(event.membership)))
  .thenReads(state => (phone = Phones.of(state.membership.member)))
  .calls(Telephone)((event, state) => …)
```

The first step is keyed by the parameters, the command's input or the triggering event's data. Each further one is keyed by a path into the state of all the steps before it, and what it reads joins that state. All steps read up to the same head, so an event appended between the first step's read and the last one's is in none of them.

A command's append condition holds what every step selects. An event that changes what a step found conflicts as much as one that changes what was read by it. An automation has no such condition, on its first read step or any other. It calls a port, which no condition can take back, and the command it issues reads and guards for itself what it decides on. So what an automation read may have changed once its port answers or its command appends, and more read steps don't change that.

## What a step selects

A step selects fields and computes nothing, as every path does. Two words let a path go on where a field holds no single value:

- `present` goes through an `Option`, however many are nested, and `state.club.present.shelf` is optional.
- `each` goes through a `Map`, by its values, or another collection to everything in it, and `state.clubs.each.shelf` is a set. What is optional or a collection inside it is gone through as well, so nothing absent is in the set. `each` isn't offered on an `Option`: `state.memberships.present.each.member` says both, and stays optional.

**A read's state has the shape of the path that keys it**: an `Option` around it once the path went through something optional, and in it a `Map` from each key once it went through several, holding only what is there. That gives four shapes, the state, an `Option`, a `Map` and an `Option` of a `Map`, and each is a path's start for the next step. An absent key and a set without keys stay apart: a book no club owns has no memberships (`None`), and a club nobody is in has none (`Some(Map())`).

The path itself keeps its honest type, `Option[Option[A]]` for an optional field of something optional, and only a read that takes it for a key makes the two one absence. We chose this over a path that flattens as it selects. That needs a match type on the field's type, which gets stuck on an opaque type, and the application's identifiers are opaque types. The keys are found by givens instead (`Keys`), which only have to unify. A path also reads a field by its place, resolved at compile time, because the state of a nested model is a named tuple, which has no names at run time.

## What a step reads

- The read steps of a command or an automation read what its inline `.reads` may: keyed projections, holders of constraints' values and global projections, never a decision model. The model stays the one it declares inline.
- A command or an automation that reads a named model has no `thenReads`. The model has steps of its own, which either reads whole, and a reader that added to them would read a second, unnamed model. The type that `.reads(Model)(…)` returns doesn't offer the method, so there is no rule to check.
- A decision model's steps also nest other models, bound to what the steps before found. What was found is often optional or several, so a parameter that takes one value can be bound to either, and the nested model's state then has the shape of its bindings, by the same rule: `Organizing((conference = state.seats.conference))` is optional. Several bindings combine, and at most one of them is several, because nothing says which one's keys the `Map` would be under. A parameter declared `optional` or `each` takes exactly that shape, as the model says itself what it reads without a value.

This holds in a model's first step too, so binding an optional parameter to a nested model's single one, which #59 refuses, now reads the nested model as an `Option`. We chose it over refusing a nested model in a step, which would leave steps without the reuse that ADR 0008 is about, and over a rule for the steps alone. A command or an automation still binds a named model with exactly its parameters' shapes, so it gets the state the model declares.

## Consequences

- `reads` is offered once, by what `command(…)`, `decisionModel(…)` and an automation's `.triggeredBy(…)` return, and `thenReads` only after it, so a command reads right after `command(…)`, and `.emits(…).reads(…)` no longer compiles. Before, a second `.reads` silently replaced the first model. A step's entry that repeats a name of an earlier step doesn't compile.
- A step starts once the steps before it have read everything they select, and folds once its own items are read. So no handler ever sees a part of what its projection selects, such as the one event of a club that the member's own read happened to hold. Steps cost one read each, one after the other, and a holder read one more. Reads that don't depend on each other belong in one step.
- A command's condition is what the steps select at the end (ADR 0016). A key that was found and then lost again within the history is in neither the state nor the condition, so a later change of what it names doesn't conflict.
- `EventModel` reaches the projections, the constraints and the nested models of every step, so `validate` checks them like the first step's. `Interpreter.query`, the query a model starts reading with, is what its first step selects, or the first one after it that selects anything: a step that selects nothing is passed over.
- `of` is written once, for projections and holders alike, and takes any path that leads to a key.
- An automation's read steps are those of its decision model, which the one step of ADR 0033 already read, so both runners take them without a change. What a fold throws in a further read step is `Unreactable` at the event's position, as in the first one. The automation reads its model once per event, so its read steps add their reads to every event it handles.
