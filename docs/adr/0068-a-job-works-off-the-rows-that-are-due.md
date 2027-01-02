# A job works off the rows that are due

Extends ADR 0015: an event model declares its jobs beside its automations. Extends ADR 0033: an attempt of a job is the
step of an automation, with a row in the place of the event. Amends ADR 0064: a job refers to a read model as well, and
takes its lookup by name for the reason an event model takes its read models by name. Amends ADR 0073: what delivers the
read model of a lookup of what is due is part of the lookup's type. Beside ADR 0004 and ADR 0065, which are about
automations. Extended by ADR 0071: how a store takes the rows, and what it keeps of them. Extended by ADR 0072: what
counts as a failure of a row, and how a store gives one up.

An automation is a poor fit for work that waits. It takes events in the order they were recorded, so what somebody asked
for just now comes after a thousand requests that were made at once. It can't begin later, such as in 30 days. And
nobody sees what it has yet to do, other than that its checkpoint is behind.

A **job** (#178, part of #170) works off the rows that a lookup of what is due finds (ADR 0073). For a row it may read a
decision model and call a port, and it issues a command, whose events move the row on or take it off the list:

```scala
val translateAbstract = job("TranslateAbstract")
  .takes(OpenTranslations.byUrgency)(true)
  .reads(row => (submission = Submission.of(row.key)))
  .calls(Translator)((row, state) => Option.when(state.submission.isOpen)(row.state.text))
  .issues(recordTranslation)((row, state, answer) => Some(Translation(row.key, answer)))
  .drops(AbstractChanged)
  .givesUp(attempts = 3)(recordFailure)((row, state) => Failure(row.key))
  .metadata(_ => translator)
```

**Use an automation for what follows from an event at once,** such as the mail that confirms a registration. **Use a job
for what has a priority or a due date, or what somebody wants to see waiting,** such as a translation or a reminder.

**There is no queue table.** What is open follows from the events, like everything else a read model shows. A queue
beside them would be a second truth: a command would have to write to both, whatever makes the work pointless would have
to find it in the queue, and a new kind of work would start empty, whatever is open by then. As it is, a command that
closes something takes it off the list, a rebuild restores the list, and an application shows what waits with the lookup
the job works with.

**A job takes its rows from an inline read model,** or doesn't compile. An async one could still show a row whose
command was accepted already, and the job would take it again.

**The filters of its lookup are given their arguments where the job is declared,** and the time is the one argument that
isn't, as it is always the runner's. A read model never lets go of a row, and every row has an instant, so a filter is
what takes a row off the list once it is done. Two jobs can share one lookup with other arguments. We considered taking
lookups without a filter only. A row that is done would then need an instant that never comes, which says something else
than that it is done, and which the backlog would count as due later. We also considered arguments that are settings or
computed for each step. But which rows a job works on is what it is, and a scenario would have to give them each time.

**A job always issues a command,** whatever its port answers, as nothing else can take the row off the list. It may
still skip the row, by building no request or no input, which leaves the row where it is.

**It declares how many attempts a row has, and the command that follows the last one.** Neither can be left out, so
every job says what becomes of a row that keeps failing. That command is given the row and what the decision model reads
by then, calls no port, and can't be skipped, so its input isn't optional. Both are part of the declaration and no
settings, because they decide what gets lost. The number is a positive literal, as a version is. A job's `drops` holds
for both of its commands, and its metadata stamps the events of both.

**The step is written once.** `Reaction.step` takes an event or a row, and `Reaction.givingUp` the row after its last
attempt, and all of them go through the same function. So a job ends in the reactions of an automation, other than that
it never only calls its port. `Reaction.reaches` and `Reaction.reachesGivingUp` say what each can lead to, and the law
holds for both. The step takes a row that is there and due. Whoever finds none is idle and takes no step.

**Fresh values are derived** from the job's name, which of its two commands it issues, the row's key, the position of
the last event in the row, and the value's name. An attempt made again mints the same ones, and a row that changed mints
others, as it is another piece of work. Which command it is belongs to it, because both may be issued for one row at one
position, and what they mint are different things. The position is enough to tell one piece of work from the next, as
every event in a row moves it. An automation masks the id of its event with a hash of names. A key is no id but text of
any length, so a job's values are the start of a SHA-256 hash, over every part with its length in front of it.

**A scenario names the row by its key** and gives the time, the supplied values and the port table. `whenAttempted` is
any of the attempts, as they are all alike, and `whenGivenUp` what follows the last one. If no event made the row, or
the lookup doesn't find it at that time, the job is idle. The Pure runner has no store to ask, so what a lookup
compares, and how, moved from the stores to `core`, and the in-memory store asks there as well.

## Considered

- **Jobs as automations with a lookup for a trigger.** An automation has a checkpoint, starts at the head, takes each
  event once and may issue nothing. None of it holds for a job, which has no checkpoint and starts with whatever is open.
- **A last command that gets the error.** An error may quote personal data and differs with each provider. What the domain
  should record about a failure belongs in the port's response.
- **A last command that is optional.** The row would stay and be taken forever, or be left out without anybody knowing.
- **A last command that skips.** The row would stay as it is, after the job said that it is done with it.
- **A job that watches its row** and is cut off once it changes. What the port did is done by then. The command reads what
  it decides on and guards it, so it can tell whether the answer still counts.

## Consequences

- **A job is at least once,** like an automation. Its port may be called again for a row, and its command decides by what
  is so by then.
- **A command has to move its row.** Nothing but its events takes the row off the list or changes when it is due. That
  they do isn't checked by types. A store counts it as a failure if they don't (ADR 0072).
- **`EventModel#validate` refuses a job** whose read model or one of whose commands the event model doesn't declare, that
  drops what neither command can return, or that gives its lookup an argument no two stores compare alike, which would
  otherwise only fail once the job looks for its rows.
- **No job is named like an automation,** as what a store keeps of either, it keeps by its name.
- **The ports of a job are ports of the event model,** so the runners don't compile until they are bound.
- **`Unreactable` names the position of the last event in the row,** as it names an event's for an automation. It doesn't
  hold the key, which may be personal.
- **Renaming a job derives other values** for the rows it was working on, as renaming an automation does.
- **A scenario can't give a row that no event leads to.** Its history has to.
- **`core` depends on circe,** as what a lookup compares is the JSON that a store keeps of a row's state.
