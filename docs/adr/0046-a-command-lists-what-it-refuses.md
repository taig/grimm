# A command lists what it refuses

A command lists the rejections its `decide` may return with `rejects`. Most of them come from a few checks that many commands share, so listing them one by one repeats itself. `rejects` now takes them in groups, and a group sits beside the check that leads to it:

```scala
object Chairing:
  val ConferenceNotFound = rejection("ConferenceNotFound")
  val NotChair = rejection("NotChair")

  val refusals = (ConferenceNotFound, NotChair)
  type Refusals = Rejection.Values[refusals.type]

  def check(…): Either[Refusals, (Slug, UserId)] = …

command[CancelSession]("CancelSession").rejects(Chairing.refusals, SessionNotFound)
```

A group is a tuple of rejections and of further groups, as deep as wanted. A command holds every rejection of its groups once, in the order they are listed, even if several of its groups share it. A rejection is only the same as itself, so two different ones of one name are both kept, and `EventModel#validate` refuses them, whichever groups they are in.

`rejects` itself stays, as does `emits`. Leaving it out and reading the rejections off the type of `decide` would be shorter still, but **Scala widens a union that it inferred itself.** A `decide` that returns `Left(ShelfFull)` in one branch and `Left(TooManyLoans(3))` in another is inferred to return `Rejected["ShelfFull" | "TooManyLoans"]`: the names are still there, but the data of `TooManyLoans` is gone, and with it what a caller matches on. It depends on how a `decide` is written whether that happens. In a trial with the 15 commands of an application that list refusals, 5 lost theirs that way.

We chose this over:

- **Inferring them and having each `decide` that loses its union spell out its type.** Nothing tells the author that a command has lost them. It compiles, and only a caller notices.
- **Inferring them and listing the values alone,** without holding `decide` to them. The list is needed anyway: `EventModel#validate` looks for two rejections of one name and for those that an automation drops in vain, and a scenario is read back by the names. Unchecked, it would drift from what `decide` returns.
- **Flat lists that are concatenated,** such as `.rejects(Chairing.refusals ++ …)`. That joins two groups, but a single rejection has to be wrapped in a tuple first.

## Consequences

- **A rejection that `decide` returns and no group holds doesn't compile,** and the message names it. If a check that is typed by its group returns it, the message names that group's type instead, such as `Chairing.Refusals`.
- **A command may list more than it returns.** Neither the compiler nor `validate` notices, as before.
- **A group has no name of its own.** Only its rejections are part of the event model.
