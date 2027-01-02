# An automation sets aside an event that fails

Amends ADR 0004: an automation's checkpoint no longer waits for the contiguous prefix of the events in its window. It
moves past an event as the event is taken, and an entry keeps the event until it is handled. Amends ADR 0009: signals
report each event that failed, the one that succeeded after that and the one that was given up, the status shows what is
set aside, and settling answers with what failed. Amends ADR 0012: an automation that only calls a port, with a
concurrency of one, is no longer an ordered outbox. Amends ADR 0029: an automation that is switched off keeps what it
set aside. Amends ADR 0031: what of the events before a checkpoint is still open is kept beside the registry. Amends ADR
0033: an unanswered port and an undropped rejection neither stop a runner nor are raised by `settle`. Extends ADR 0032:
a backend keeps the entries. Amended by ADR 0069: a port that asks to be left alone fails no event, the automation
pauses, and that takes nothing of the time for which it tries an event. Amended by ADR 0070: an entry says which attempt
at its event runs, and an attempt that a crash left behind counts as a failure. Amended by ADR 0071: the key of an entry
may be that of a row, which a job took. Amended by ADR 0074: the status lists at most 20 of the events that an
automation set aside, and counts the others. Amended by ADR 0075: an entry says when its event was first tried as a time
on the wall, and how long the automation had paused by then. What the store failed the automation with is cleared once
it is done with an event, and not as it takes one. The step after a restart waits for what it starts as well, if the one
before the restart failed.

An automation goes on past an event that fails (#171, part of #170). Before, it stopped there until the event succeeded,
so one mail that no provider accepts held up every other mail. Now the event is **set aside**: the automation tries it
again after a pause that doubles with each failure, and handles the events after it meanwhile.

**An event is taken and noted in one transaction.** It writes an **entry** that the event was started, and moves the
checkpoint past it. Once the event is handled, its entry is deleted. So the checkpoint says what was taken, and the
entries say what of that is open: what runs, what was cut off or crashed, and what failed. An event is never lost
between the two, a slow one holds up nothing but its own place in the concurrency window, and after a crash only what
was running is handled again, which counts as a failure of it (ADR 0070).

**An entry** names its runner and holds the event's position and when it may be tried again. Once the event failed, it
holds when it was first tried, how often it failed and the class of the last error. While the event is being tried, it
holds on which node and since when (ADR 0070). It never holds a message or data, for the reason a signal doesn't (ADR
0009). Its key is a sum with one case, the position of an event, which Postgres keeps as JSON, so another kind of runner
can key its entries by something else in the same table. The backend only keeps entries. What is tried next, and when,
is decided in the store, and every time in an entry is the node's (ADR 0030).

**What failed is either the event or the store.** An event fails if its port didn't answer, if its command ended in a
rejection that the automation doesn't drop, or if something declared threw: the automation's request, input or metadata,
its command's decision, or an inline read model that folds what the command emitted. A defect Grimm finds in what was
read or written for the event is the event's failure as well, such as an event that doesn't decode, because trying
something else first can't hurt and waiting for it doesn't help. Everything else is the store's: a connection that is
lost, the store-wide lock that isn't free in time. Then nothing is known about the event, so its entry stays as it is
and this costs no attempt, and the runner backs off, as it did before. An application version that was replaced writes
no entry at all.

**Each attempt starts over.** It reads the decision model anew, so an event that became pointless meanwhile is skipped,
and derives the command's fresh values from the event's id, so they are the same each time.

**Retries and new events take turns,** and both count towards the concurrency window. So an outage that left thousands of
events behind delays a new one by one retry at most, and a stream of new events doesn't keep the old ones waiting for
good. An automation with a concurrency of one still does one thing at a time. We considered a window of its own for
retries, but then no setting would say how many requests a provider gets at once.

**The pauses are a setting per automation,** `Store.Settings.Automation.pauses`, from a second up to an hour by default. A
runner that fails as the store does keeps the store's own `backoff`, up to a minute: one probe of a database is cheap,
while hundreds of events that fail for good would call their port all day. An event is tried for good, unless its
automation says for how long.

**An automation gives up an event after the time it declares** (#172), `.givesUp(after = 1.day)`, and never if it
declares none. An event that still fails once the time is over is given up: its entry is deleted, and
`Signal.Automation.GivenUp` names the event's position, how often it failed and the class of the last error. Nothing else
tells of it, so a failure that the application should record belongs in the port's response, as before.

- **The time counts from the first attempt,** which the entry holds, so it goes on across restarts and deploys. Counted
  from when the event was appended, a backlog or a day without runners would use the time up before anything was tried.
- **Only a failure gives an event up, never the time alone.** So each event is tried once at least. One whose time ran
  out while nothing ran, or while its automation was switched off, has another attempt first. An attempt that was cut
  off in good order isn't counted, so an event that never failed has its whole time yet. One that crashed is, and is
  judged by when it began (ADR 0070).
- **The last pause ends with the time,** so an event has its last attempt right as its time is over. With whole pauses,
  which double, a time of ten minutes would end after 17, or after eight without that last attempt.
- **It is declared and no setting,** unlike the pauses beside it, because it decides what gets lost. That must not depend
  on the environment, and it reads beside the command and the rejections that are dropped.
- **It is no part of the application version** (ADR 0056), as it changes nothing about what a store holds. The node that
  runs the runners goes by its own declaration when an event fails. So another time also applies to what was set aside
  before it was deployed, and nodes that declare different ones share a store.

**`settle` handles whatever is due** by the node's clock, sets aside what fails, and answers with a `Settled` that lists
every event that failed, with what it failed with. It tries none of them again itself, however short their pause is, so it
ends. We considered raising the first failure after everything else was settled, but a test that expects a failure would
then have to catch it to go on, and one that expects several would see one.

## Considered

- **Keep the checkpoint at the oldest open event,** as the window did, and note only what failed. What was handled after a
  slow event would still be handled again after a crash, and a single event that fails for months would hold the
  checkpoint for months.
- **Give up by default.** An event nobody handled is only visible in a signal. Something that is tried for good shows in
  the status until somebody solves it. So an automation has to say that it gives up.
- **Give up after a number of attempts.** What makes an event pointless is how old it is, such as a reminder nobody
  needs after a day. How many attempts fit into a day follows from the pauses, which are a setting, so changing those
  would change what gets lost.
- **Keep what was given up in the status.** Nobody would ever take it off that list, and nothing tries it again. An
  automation whose failures somebody has to look at doesn't give up.
- **Keep the order.** Every event of an automation would have to wait for the one that failed, which is what this ends.
  An option to keep the order, or to keep it among the events with the same tag, can be added once something needs it.
- **Ask the handler whether an error is worth another attempt.** A provider's errors are rarely that clear, and an
  unneeded call every hour is cheap. What the domain should record belongs in the port's response.

## Consequences

- **A later event may be handled before an earlier one that failed.** With a concurrency of one, an automation takes the
  events in their order, but only as long as none fails. So it isn't an ordered outbox, and a port that needs the order
  has to get it from the request, such as a version or a position that the receiver compares.
- **A command must tolerate that as well.** Its decision reads what is so by then, so this is no more than what "at least
  once" already asks of it.
- **A checkpoint at the head doesn't say that everything was handled,** only that it was taken. A test that runs the
  runners waits for what an automation leads to, such as a request of its port, or settles the store instead.
- **A test that settles has to look at the answer,** as a port that fails no longer fails the test by itself:
  `settled == Settled(Nil)`.
- **Async read models and the erasure runner still stop at the event they fail at.** A row that left out an event would be
  wrong, and a key that wasn't destroyed has to be.
- **After a store failed, the next step waits for what it starts.** A runner hands events to fibers of their own, and its
  steps don't wait for them. If they all fail because the store does, steps that only start something would look like
  successes and end the backoff each time. So the step after a failure ends with the event it started, until one ends well.
- **An entry outlives the store that wrote it.** How often an event failed, since when it is tried and when it is due
  carry over a restart and a deploy. What an automation has open goes with its registration, in the takeover by a
  version that no longer declares it.
- **What was cut off in good order is due at once** and is tried again without being counted. A crash is counted, and the
  event waits for its pause (ADR 0070).
- **The position an entry names is always before the checkpoint,** so nothing finds the event by going on from there. The
  runner reads the one event at that position.
- **Every attempt at an event costs two small transactions** beside what its command appends: one that says that it
  began, which also takes the event if it is its first one, and one that says how it ended. Before, it was one, for the
  checkpoint.
- **`store.step` sets an event aside as well,** and still answers with its reaction. It handles an event that is due again
  before a new one.
- **A port's handler that dies or cancels itself didn't answer,** like one that raises an error. Otherwise, it would take
  the runner down with it, which is what setting aside is to prevent.
- **Postgres keeps the entries in a table of its own,** `entry`, indexed by when they are due. It is empty most of the
  time.
