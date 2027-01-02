# The status shows each kind of runner by what it does

Implements #181, part of #170. Extends ADR 0032: a backend answers what a status shows of a runner. Amends ADR 0009: the
status shows the jobs, and what automations and jobs attempt. Amends ADR 0029: whether a job is switched off is read
from the settings of the node that is asked as well. Amends ADR 0065: the status no longer lists everything an
automation set aside. Amends ADR 0070: a crash that nobody counted yet shows in the status. Amends ADR 0071: the status
shows the jobs. Amends ADR 0072: it shows the rows that a job gives up apart from those that it tries again. Amended by
ADR 0075: the status says since when something failed, pauses or backs off.

`store.status` said the same four things of every runner: its checkpoint, how long its oldest pending event has waited,
what it does, and what it set aside. A job has no checkpoint and no events that wait, but a list of rows.

**Each kind of runner has a case of its own,** `Status.Runner.ReadModel`, `Erasure`, `Automation` and `Job`. The first
two have their progress: a checkpoint, and how long the oldest pending event has waited. An automation has that and what
it attempts. A job has its backlog, what it attempts, and what it gives up. What a runner can be in differs as well.
Only an automation or a job pauses or is switched off, and only one that never skips an event backs off at a position.
So a read model that pauses, or a job with a checkpoint, can't be written down. Breaking everybody who reads the status
is the price, and the compiler finds them all.

**The backlog of a job is what it would take.** It counts the rows that are due by the clock of the node that is asked,
and says since when the first of them is, and how many are due later and when the next one is. It leaves out the rows
that the job works on, and those that wait for their next attempt, as it would take neither. Once the pause of such a
row is over, the row is due again. So if the number that is due goes down, the job keeps up, however many rows fail
beside it. `store.backlog` still counts every row that the lookup finds, as it knows of no job.

**An entry counts as long as its row is what was taken** (ADR 0071): on the list of the job, and at the position that
the entry holds. One that is left over, as an event changed the row or took it off the list, is deleted only once the
job has nothing to take, which may take days. Until then it says nothing, and the status lists neither a failure nor a
run for it.

**What was begun is running, crashed or set aside,** and only ever one of them. That goes for the events of an
automation and for the rows of a job alike. Each comes with how often it failed and the class of the last error.

- **Running** is what was started by the node that holds the runner lock.
- **Crashed** is what was started by any other node. Nothing else tells that it crashed: it is counted as a failure only
  once the runner comes across it (ADR 0070). That is a moment later most of the time, but not while the runner pauses,
  is switched off, or has more urgent rows to take. Listed as running, it would look like a call that hangs, and left
  out, nothing would say why the row isn't due. What a node does that settles without the runner lock looks like this as
  well.
- **Set aside** is what failed and waits, with the time of its next attempt.

**An event that was taken but never tried is pending.** A pause or a stop takes back the attempt, but not the checkpoint
(ADR 0070). The oldest pending event may thus be before the checkpoint. Otherwise, an automation that pauses for a day
would show that it is at the head and nothing waits.

**A row that is being given up is apart from those that are tried again,** in `givingUp` instead of `attempts`. It
failed as often as the job declares (ADR 0072), so all that is left is the last command, and that is running, crashed or
set aside like an attempt. For a moment, this is normal. A row that stays there needs somebody, as the job can neither
do its work nor give it up. Between rows that only failed a few times, or as a number of failures to compare with what
the job declares, nobody would see that. It has a count and a limit of its own, so neither kind hides the other. An
automation has nothing like it: it gives an event up at once.

**At most 20 of what is set aside are listed, and the rest is counted.** They are those that failed most, and among
those that failed as often, those due first. A provider that is down for an hour leaves thousands, and each of them says
the same. The one that failed most is the one that needs somebody. What runs is listed in full, as it is no more than
the concurrency allows. The limit is a constant: whether something is switched off stays the one thing that the status
reads from the settings, so every node lists the same.

**The backend does the counting,** with two operations. `attempts` answers with the entries of an automation that are
listed, and how many more there are. `workload` answers with the same for a job, told apart by how many attempts the job
declares, and with its backlog. One statement reads all that is said of a job, so its numbers are as of one moment and
add up.

**A row is listed by its key and its position, and never with its state.** The key may be personal, such as an email
address, so whoever shows the status has to know that (ADR 0071). The position is what the message of an error names,
and says which piece of work it was.

## Considered

- **Optional fields on one shape of runner,** such as a checkpoint that a job doesn't have. Every reader would have to
  know which of them go together.
- **The same numbers as `store.backlog`.** They count a row that failed and waits for an hour as due for that hour. If a
  hundred rows fail for good, a job that keeps up would look like one that is a hundred rows behind.
- **List everything, and leave the limit to whoever shows it.** It would read thousands of entries on each request,
  which is most often a dashboard's, just as something is down.
- **The limit as an argument of `status`,** or a setting. Nobody needs more to see what is wrong. An application that
  wants to show every row has the lookup.
- **One list, with a mark on each row that is given up.** As these failed most, they come first, and with more than 20
  of them, none of the others would be listed. The number of the others would also say nothing about which they are.
- **Since when something runs.** A start is kept by a clock that stands still while the runner pauses (ADR 0070), so
  that no time can be told from it that means anything on the wall.
- **Read the whole status in one transaction.** It would hold a snapshot for as long as the largest backlog takes, or
  make one statement of it that grows with the event model. Nobody compares two runners to the millisecond.
- **An index for the entries by how often they failed.** It would be written with each failure, for a list that is
  rarely read. Counting reads them all anyway.

## Consequences

- **The status is read piece by piece.** Every checkpoint and pause is as of one moment, then comes the head, then who
  holds the runner lock, and then each automation and each job. So an event that is taken in between may show as pending
  and as running. What a node attempts that took the runner lock in between shows as crashed, until the status is read
  again.
- **The backlog of a job takes longer the more rows are on its list,** due or not, and a little longer with each one
  that failed. With 200,000 rows on Postgres 18 on a laptop that did little else, `workload` took about 50 ms, 60 ms with
  1,000 of them failed, 100 ms with 10,000 and 240 ms with 100,000. `backlog` alone took 35 ms. The attempts of an
  automation took 2 ms with 1,000 set aside, 12 ms with 10,000 and 80 ms with 100,000. On the same laptop under load, all
  of it took about twice as long. Ask for the status every few seconds and not for each request of a user.
- **A node with another version of a job's declaration may show another backlog,** as it asks with the arguments of its
  own, and it tells the rows that are given up by its own number of attempts. The names of the jobs are part of the
  application version (ADR 0056), and what they take and how often they try isn't.
- **A row that changes while the job works on it shows as due,** and no longer as running. The job takes it as it is by
  then, once it is done with what it was.
- **A switched-off job shows what it would have to do,** so an operator sees what comes once it is on again.
