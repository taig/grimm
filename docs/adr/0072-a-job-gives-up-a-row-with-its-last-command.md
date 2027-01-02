# A job gives up a row with its last command

Extends ADR 0068: a store issues the last command of a job. Amends ADR 0071: an attempt that leaves its row as it was
failed, a job tries a row as often as it declares, and settling tries it once more to give it up. Amends ADR 0009:
signals report each failure of a row, one that succeeded after that and one that was given up, and name the row by its
key. Amended by ADR 0074: the status shows the rows at their last command apart from those that are tried again.

A job declares how many attempts a row has, and the command that follows the last one (ADR 0068). This is how a store
keeps to that (#180, part of #170).

**A row that failed as often as the job declares has used up its attempts.** After each failure before that, it waits for
a pause that doubles, as an event does (ADR 0065). After the last one, the job issues its last command, which calls no
port and whose events move the row on or take it off the list. Only once that command was accepted and the row moved is
the row **given up**.

**Nothing else is kept of a row for that.** Its entry says how often it failed, and the job how many attempts there are.
If the first number has reached the second, the row is at its last command. So that outlasts a restart, a deploy and a
crash, as the number does, and there is no second statement that could disagree with it. The last command's own failures
count on from there, so the status shows the rows that are stuck there with the highest numbers.

**The last command is the next thing that is due.** The entry of a row whose last attempt failed is due at once, and the
job finds the row by its urgency, like any other. Most often it takes the row right away, as it was the most urgent one a
moment ago. If the process ends in between, whoever runs the job next finds it. We considered issuing the command in the
place of the attempt that failed, without looking again. It would save one look at the list for a row that is given up,
which is rare, and need the other way all the same, for a process that ends between the two.

**A row that is as it was failed.** A command may be accepted without an event, or with events that aren't folded into
the row, may end in a rejection that the job drops, or the job may skip the row. An automation is done with its event
then. A job isn't: the row is still the most urgent one, so the job would take it again at once, call the port again, and
never get to another row. So once a step ended without an error, the job reads the row again. If its position is the one
it was taken at, this is a failure like any other, `Defect.Unmoved`.

- **The position decides, not the state.** Every event that is folded into a row moves its position, and nothing else
  changes the row. A row that hasn't moved is also still due: the lookup's filters compare its state with arguments that
  the job declares, and what was due once stays due.
- **It doesn't matter whose event moved it.** If another command closed the row while the port was called, this one's
  rejection may be dropped, and nothing is left to do. A row that moved and is still due is another piece of work.

**A row whose command moves it and leaves it due has all of its attempts again.** To Grimm, that is progress: it can't
tell a row that gets on step by step from one that never gets done. So a job whose command always does this calls its port
over and over, without a pause, as an automation does that triggers itself. Its command has to say when the row is done.

**If the last command fails, it is tried again after the longest pause, for good.** It fails if it is rejected for a
reason that the job doesn't drop, if something throws, if its process crashes, or if it leaves the row as it was. There is
nothing left to fall back on, and dropping the row silently is what a job exists to avoid. The port isn't called again,
so this costs a command an hour by default. It ends once the command is accepted, which takes a new version of the
application most of the time, or once an event moves the row.

**A pause of the job holds the last command up as well,** although that calls no port. A paused job starts nothing (ADR
0069), and with one exception it would have to look for the rows that used up their attempts, past thousands that
didn't, each time anything is appended. All that is late is that a failure is recorded, and the pause ends within half an
hour, unless the port named a later time.

**The number is no part of the application version,** as the time of an automation isn't (ADR 0056). Nodes that declare
different numbers share the store, and the one that runs the job goes by its own. With a smaller number, a row that failed
that often already gets its last command once its pause is over, without another attempt. With a larger one, a row that
wasn't given up yet has attempts again.

**Signals report what becomes of a row,** `Signal.Job`, as they do for the events of an automation: `Failed`, which says
when the row is tried again, or that this was the last attempt, `GivingUpFailed` for the last command, `GivenUp`,
`Recovered`, `Crashed`, `Skipped` and `Dropped`. `GivenUp` comes once the last command was accepted. As the last attempt
failed, that isn't certain yet: an event may move the row before, or the command may fail.

**They name the row by its key,** which is the only value of a tag in any signal. A row has no other name. The position
of its last event says which piece of work it was, but that event may be about anything. So a handler that writes signals
down has to know whether a key is personal, which ids that mean nothing outside of the application aren't.

**Settling tries each row once, and gives it up once.** So a row whose last attempt fails as a test settles is given up
within the same call, and if that fails as well, settling ends and says so. It looks once more whenever something ended
that it worked on, so that holds for any concurrency. `Settled.Failed` tells the two apart, as what was tried is a
`Tried.Row` or a `Tried.GivingUp`.

## Considered

- **A column that says that a row is being given up.** It would be a second answer to what the number of failures says,
  and a deploy with another number would have to correct it.
- **Count the failures of the last command on their own.** Nothing decides by them, as it is tried for good.
- **Pauses that grow for the last command, from a second on.** A command that is rejected or throws does so again a second
  later. Only what changes in between helps, and that takes longer.
- **Compare the states before and after.** An event that leads to the same state, such as a note that the provider was
  asked, is progress that the application recorded. Any event in a row makes it another piece of work (ADR 0071), and this
  would be an exception from that.
- **Have the type of a command say that it moves the row.** That it emits an event type that the projection handles is
  known from its declaration, but not that it emits one each time, nor that the event is tagged with this row.
- **Leave a skipped row alone until an event changes it.** It would wait without anybody knowing, and a row is often
  skipped because of something that isn't in it. A skip that is meant to end the work is a command that says so.

## Consequences

- **A job that skips a row as nothing is to be done gives it up in the end.** Its last command has to be right for that as
  well. If it isn't, have the lookup not find such rows, or issue a command that closes them.
- **Every step that ends without an error costs another read,** of one row by its key.
- **With a concurrency above one, other rows may run between a row's last attempt and its last command.**
- **If a node stops between the events of the last command and its signal,** nothing reports that the row was given up.
  The events do, so what matters about it belongs in them.
