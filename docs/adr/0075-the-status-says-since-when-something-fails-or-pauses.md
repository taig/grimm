# The status says since when something fails or pauses

Implements #184. Amends ADR 0074: the status says since when something failed, pauses or backs off. Amends ADR 0069: an
entry holds times on the wall, and how long its runner had paused by then, in place of times of a clock that stands
still, and an answer to a call from before a pause starts the time of that pause over. Amends ADR 0070: the start of an
attempt is a time on the wall as well. Amends ADR 0031: a registration says since when its runner pauses or fails, and a
failure of an automation or a job stays there until one of them is done with something. Amends ADR 0065 and ADR 0071: a
runner that failed before a restart goes on carefully after it, and settling clears what the store failed a runner with.

The status said how often something failed and until when a runner pauses, but not since when. Ten failures may be from
the last minute or the last three days, as the pauses between them differ. And a pause only says when it ends, however
often it was renewed. So nobody could tell a provider that was busy for an hour from one that hasn't answered since
yesterday.

Now the status says it of three things, each time as a time on the wall:

| | Since |
|---|---|
| An event or a row that failed, `Status.Failure` | the first attempt that failed began |
| A runner that pauses, `State.Paused` | its port asked to be left alone for the first time, without an answer after that |
| A runner that backs off, `State.BackingOff` and `State.BackingOffAt` | it failed for the first time, without getting anything done after that |

**An entry holds a moment: the time on the wall, and how long the runner had paused in all by then.** An automation
gives an event up after a time that stands still while it pauses (ADR 0069), and for that, an entry held times of a
clock that does the same. On the wall, such a time means nothing. If the runner ever paused for a day, it is a day too
early, and ADR 0074 was right not to show it. From two moments, the store can still tell how long the runner didn't
pause in between: it is the time between them, less what it paused for in that time. So nothing changed about when an
event is given up, and no time is left that only Grimm can read. The start of an attempt is a moment as well, as a crash
makes it the time since which the event or the row has failed.

**An event that changes a row starts that over,** as what failed before was another piece of work (ADR 0071).

**A pause keeps the time of the first one.** If the port asks to be left alone again before it ever answered, the next
pause takes that time over from the one before, along with how often it was asked for. Something other than "not now"
that the port raises is no answer either. Once it answers, the pause goes, and the next one starts over. With a
concurrency above one, the answer may be to a call from before the last pause. That doesn't end the pause (ADR 0069),
but the port did answer, so the time starts over then.

**A failure of a runner keeps the time of the first one,** until the runner gets something done. It was cleared before
with the first step that got through. That ends the backoff, and says little else. An automation or a job may only have
taken its next event, counted a crash, or met a pause, and then the store fails it again. So once a step gets through,
the failure stays on record, marked as `resumed`, as a pause that is over does until the port answers. The status
doesn't show it then. If the store fails the runner again, that takes the time over.

**An automation or a job got something done** once it was done with an event or a row, or if nothing is left that it
isn't done with. An attempt that failed by itself is none, and neither is one that was refused. An async read model and
the erasure runner go through the events one by one, so with them, every step that gets through is one. What was started
before the store failed the runner, and ends well while it backs off, counts as well.

**A restart changes nothing about that,** even if the process was killed while it backed off, so that the next node
finds a crash. The first step of a new process also waits now for what it starts if the last one failed, as it did
within a process (ADR 0065). Otherwise, it would seem to get through each time, and the backoff would start over. A
takeover that has the erasure runner erase again what it erased already (ADR 0057) keeps its failure as well.

**What couldn't be recorded counts as well.** While the store is out of reach, a failure can't be written down. The
runner remembers when the first one was, and the next one that can be recorded says so.

**A failure that comes too late goes by itself.** A node that lost the runner lock without noticing may still record
one, while the next node runs the runners and everything succeeds. Each look for something to do reads the registration
anyway, so the next node finds it there, and clears it once it is done with something.

All of it is kept in the store, beside what it is about. So every node answers alike, and neither a restart, a deploy
nor another node that takes over the runner lock changes any of it. Each time is by the clock of the node that ran the
runners then (ADR 0030).

## Considered

- **Show the time of the runner's own clock,** and say that it is one. ADR 0074 rejected that, and it still holds:
  nobody can compare it with anything.
- **Add what the runner paused in all to a time of that clock as it is read.** That is only right if it never paused
  since. With each pause, the time since which something has failed would move on.
- **Keep a time on the wall beside the one of that clock.** It takes as many columns, and one of the two times would
  still mean nothing to anybody who looks at the table.
- **Let pauses count toward the time for which an automation tries an event,** so that one time on the wall is enough.
  An event would be lost because its provider was busy (ADR 0069).
- **Keep when a runner last succeeded.** It would be written each time, for something that is rarely read. And of a
  runner that had nothing to do for a month, it would say that it last succeeded a month ago, which looks like a
  failure.
- **Tell it from the signals.** They only say when something changed, to the node that runs the runners. Whoever asks
  later would have to have kept them.
- **Say how long instead of since when.** Two answers would differ although nothing changed, and nobody could look the
  time up in a log.
- **Since when something runs,** or ran as its node crashed. The start of an attempt is a time on the wall now, so the
  reason that ADR 0074 had against it is gone. It isn't needed to tell a short failure from a long one, so we left it
  out.
- **Clear a failure with the first step that gets through,** and have the runner remember the time meanwhile. It would
  be lost with the process, and that is when somebody looks.
- **Show that a runner backs off until it got something done.** A provider that is busy for an hour right after the
  store failed once would look like a store that fails for an hour.
- **Leave the time of a pause alone if a call from before it is answered.** A job with several rows at once whose
  provider refuses some and answers others would seem to have paused for days, although it gets rows done all the time.

## Consequences

- **`Status.Failure`, `State.Paused`, `State.BackingOff` and `State.BackingOffAt` have one more field,** `since`, which
  breaks everybody who matches on them.
- **A failure counts from the beginning of its attempt,** so a call that runs into a timeout has failed since it was
  made. Nobody knows when an attempt that crashed ended, so its beginning is the one time that every failure has.
- **A runner that had nothing to do in between has still failed since the first time,** if what the store failed it with
  is still open. The same goes for a pause: if its port is asked only once a day and refuses each time, it has paused
  for days.
- **A pause that is over doesn't show, although the port hasn't answered yet.** The runner is `Running` then, until its
  port asks to be left alone once more. The pause after that says since when again.
- **After a restart, a runner that backed off waits for the first thing it starts,** and only starts more beside it once
  the store didn't fail it. It did so before only within one process.
- **Settling clears what the store failed an automation or a job with,** once it got something done, and so does a
  single step. Before, settling cleared that of an automation if it took an event, and that of a job never.
- **Migrating adds five columns.** What was kept before doesn't say since when, so some of it is as good as it can be.
  An entry from before is too early by as long as its runner had paused by then, and is given up when it would have
  been. A pause from before is taken for the only one that the runner ever had, so it may be too early as well. A
  failure of a runner from before is forgotten, and recorded again if the runner goes on failing.
