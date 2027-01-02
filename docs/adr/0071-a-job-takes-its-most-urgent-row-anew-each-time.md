# A job takes its most urgent row anew each time

Extends ADR 0068: a store runs the jobs of its event model. Extends ADR 0032: a backend answers what a job may start.
Amends ADR 0029: a job is switched off in the settings of the nodes as well. Amends ADR 0031: a job has a registration,
whose checkpoint never moves. Amends ADR 0056: the names of the jobs are part of the application version. Amends ADR
0065: an entry can be one of a row, and then says at which position the row was taken. Amends ADR 0067: a job rests
until its next row falls due. Amends ADR 0070: what was handled is done whatever its entry says, unless that is of the
row as it is by then. Amends ADR 0073: a store reads the rows that a job may start without those that wait. Amended by
ADR 0072: an attempt that leaves its row as it was failed, a row is tried as often as the job declares and then given
up, and settling does that within the same call. Amended by ADR 0074: the status shows the jobs. Amended by ADR 0075:
what the store failed a job with is cleared once the job is done with a row or has none left, or as settling gets there,
and not with the first step that succeeds. That of an automation isn't cleared as its checkpoint moves anymore either.

A job declares which rows it works off (ADR 0068). This is how a store does (#179, part of #170).

**The list says what is open, and an entry says what was started.** Each step asks the job's lookup for the most urgent
row that is due, writes an entry that it was started, calls the port, and issues the command, whose events take the row
off the list. Then the entry goes. So nothing is written of a row that waits for its first attempt, and of thousands
that are done, nothing is left. A job has no checkpoint. It starts with what is open, also when it is new.

**Each step starts at the top.** What somebody asked for just now may be more urgent than everything that waits, and
going on from where the last step was would pass over it. A row that failed has no turn of its own either, unlike an event
(ADR 0065): once its pause is over, it comes by its urgency, like any other.

**An entry counts for the row as it was.** It holds the key of the row and the position of the last event in it as it was
taken. Once an event changed the row, it is another piece of work. What failed before says nothing about that, so the row
is taken at once, however long it was to wait, and its failures start over. There is one entry per row and not one per
position, so a row that changes while it is worked on isn't worked on twice at once. It is looked at again afterwards.

**The entry is written first, and then the row is looked at again,** in one transaction. Between reading the list and
writing the entry, another node may have worked off the row, or an event may have changed it. Whoever writes the entry
keeps everybody else from doing so until the transaction ends, and whatever was done with the row before that is seen. If
the row isn't as it was on the list, the entry goes, and the job looks again. The command's own guard would have caught
most of this, but the port would have been called for nothing.

**The backend leaves out what waits.** `Backend.startable` answers with the first rows of the lookup that may be started,
each with its entry. A provider that was down for an hour leaves thousands of rows that failed, and they are the most
urgent ones. Reading them for each row that is taken, only to pass over them, would bring all of their states to the node
each time. Postgres still goes past each of them in the index, but hashes the entries that wait once instead of looking
up one for each row.

**A job with nothing to take rests until its next row is due,** or the first one that failed may be tried again, whichever
comes first. Only then does it ask for the backlog, which goes through every row that is open. It also deletes the entries
that are due but whose row is off the list or changed since, which nothing else would find.

**Settling tries each row once as it is.** It works off whatever is due by the node's clock, and what falls on the list
meanwhile. It remembers which rows it tried at which position, across all of its rounds. So it ends, also if a command
left its row as it was, and however short the pauses are.

**What automations and jobs do alike is written once.** `AttemptRunner` has the window, the entry of what runs, a crash,
a failure and its pause, a port that asks to be left alone, and settling. What differs is its source: `AutomationSource`
finds an event after the checkpoint or one that is set aside, `JobSource` a row. So a job does everything about a
failing port that an automation does, and a fix holds for both.

**The settings of a job are those of an automation,** `Store.Settings.jobs`: its `concurrency`, its `pauses`, and whether
it is `enabled`. Switched off, it takes nothing, also not in settling, and keeps what it knows of the rows that failed.

**The names of the jobs are part of the application version** (ADR 0056), as the automations' are. What a job knows of its
rows is kept by its name, and a node that doesn't declare the job would delete it in its takeover. So two nodes that
declare different jobs don't share a store.

## Considered

- **Write an entry for each row that is due.** It would be the queue beside the events that ADR 0068 decided against.
- **Go on from the last row,** with the cursor of the lookup. It is cheap, but the most urgent row comes last if it was
  asked for last. Starting over now and then would only make it rarer.
- **Read a page with room for the rows that wait,** as ADR 0073 had in mind, and pass over them in the store. That is right
  for the few that run, and is how the job passes over those. For thousands that wait, each step would read them all.
- **Retries and new rows in turns,** as an automation does. It keeps new events going beside thousands of old ones, where
  nothing says which of them matters more. A row says so itself.
- **Remember how far down the list everything waits,** and go on from there. Each command that is accepted may have put
  something further up, and so may the time that passes, so the job would have to look there all the same.
- **Key the entry by the row and its position.** A row that changed would get a second entry beside that of the running
  attempt, and could be worked on twice at once.
- **Delete the entry of a row as an event changes it.** Every append would have to know about jobs.
- **Lock the row while it is worked on.** A port may take minutes, and a transaction that is open for so long keeps
  Postgres from cleaning up. Only the node with the runner lock runs jobs, other than one that settles.

## Consequences

- **Taking a row costs about the same however many are open,** but a little more with each one that waits. With 200,000
  rows on Postgres 18, of which 100,000 were due, finding the next one took 3 ms, and 4 ms past 1,000 more urgent ones
  that had failed, 19 ms past 10,000, and about 300 ms once all of them waited. A join that looks up the entry of each
  row took about four times as long.
- **A job that has nothing left to take asks for the backlog after each append,** whatever that is about. With half a
  million open rows, that took 81 ms (ADR 0073).
- **A row that only the store fails at holds up the others.** If, say, reading its history always takes longer than the
  database allows, that is no failure of the row (ADR 0065). So the job backs off, and then takes the same row again. An
  automation goes on meanwhile, as new events have their turn.
- **A less urgent row may wait for good** as long as more urgent ones keep coming. That is what the order asks for. Whoever
  doesn't want it orders by the instant alone.
- **Any event in a row makes it another piece of work,** also one that changes nothing the job looks at.
- **A row costs two small transactions** beside what its command appends, as an event of an automation does.
- **An attempt that was cut off as its node stopped leaves nothing behind,** if the row never failed before. An event
  stays taken, as the checkpoint is past it, while a row is still on the list.
- **A node that is done with a row deletes its entry only if that is of the row as it was.** If the row changed meanwhile,
  another node may have begun with what it is now, and a crash of that one would go unnoticed.
- **`Settled.Failed` names what was `Tried`,** an event or a row. A row's key may be personal, so no message of an error
  holds it, and only the field does.
- **The first step that succeeds after the runners started clears what the store failed the job with before,** whichever
  node recorded that. Every other runner clears it as its checkpoint moves, and that of a job never does.
- **The status lists jobs by what they have to do** (ADR 0074). If the store fails a job, signals report it as they do for
  every runner.
