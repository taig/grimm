# A crash counts as an attempt, and a deploy doesn't

Implements #174, part of #170. Amends ADR 0065: an entry says which attempt at its event runs, one that a crash left
behind counts as a failure instead of being due at once, and each attempt costs two transactions. Amends ADR 0069: what
is refused as an automation pauses does have its entry written, as the attempt that began is taken back. Amends ADR
0009: a signal reports each crash. Amends ADR 0057, under which whatever an automation was handling at a takeover is
handled again as after a crash. Amends ADR 0066: who holds the runner lock also decides what crashed. Amended by ADR
0071: what is said of an event here holds for a row that a job works on, and a node that is done with a row leaves an
entry alone that is of the row as it is by then. Amended by ADR 0074: the status shows apart what crashed and wasn't
counted yet, and an event whose attempt was taken back as pending. Amended by ADR 0075: a start is a time on the wall,
and says how long the runner had paused by then.

An event that takes its process down with it, such as one whose request needs more memory than there is, was started
over and over. Nobody was left to count it, so it never got a pause, its automation never gave it up, and nothing showed
what kept crashing. Now a **crash** is a failure of the event like any other. It sets the event aside, and gives it up
once the automation's time is over.

A deploy cuts work off as well, and that says nothing about the event. So what stops in good order costs **no attempt**,
and the next node handles the event at once.

## An attempt is noted as it begins

An entry holds the **start** of the attempt that runs: on which node, and when. It is written as the attempt begins, in
the transaction that takes the event if it is the first one, and it goes as the attempt ends, however it ends. So a
start that is still there although its node is gone is a crash.

**A node that stops takes back what it cut off.** As its runners stop, they cancel everything they handle, and then
write in one transaction that none of it was ever started. An event that had failed before keeps its failures and the
time it is due at. This comes before the node gives up the runner lock, so the next one finds nothing of it.

**What was refused is taken back as well.** If the port asks to be left alone, or its runner pauses before it is called,
that attempt isn't counted either (ADR 0069).

**What the store cut off stays noted.** If the store failed while an event was handled, the entry can hardly be written.
The runner backs off and begins the next attempt on the same node, which counts nothing.

## Who counts a crash

**A start counts as crashed if its node doesn't hold the runner lock** and isn't the one that asks. Whoever comes across
such an entry as it looks for what is due, counts the crash instead of trying the event. It writes the entry only if it
is still the one it read, so a crash is counted once.

- **A start of this very node is none.** Its process is alive. It was cut off as the store failed, or as the node lost
  its connection and the lock with it, and couldn't be taken back. So a node that takes the lock again goes on without
  counting.
- **A start of the node that holds the lock still runs.** A node that lost the lock without noticing yet leaves it
  alone.

We look at each entry when it is due, and not at all of them once as the lock is taken. A node that lost the lock may
note one more start after that, and the next holder finds it all the same. It also needs no step of its own that could
fail: if the store doesn't answer, the runner backs off as always. In return, a crash isn't reported while the
automation is switched off or pauses, but once it goes on.

**`settle` and `step` go by the same rule,** although they take no lock. So whoever runs the runners, or settles on
another node, takes what they started for crashed. That is right if they were killed, and wrong if they still run. They
are for tests, and run beside no runners.

## When a crashed event is given up

An automation gives an event up that still fails once its time is over (ADR 0065). A crash may be noticed long after it
happened, as the store may have been without a node for days. So what counts is **when the crashed attempt began**, not
when it is noticed: if the time was over by then, the event is given up. Otherwise it has another attempt, which is its
last one if it fails. An event that keeps crashing is given up like that, and one that crashed once before a long
downtime isn't lost for it.

The time counts from the first attempt that failed, a crash included. One that was cut off isn't counted, so an event
that was only ever cut off has its whole time yet.

## Cutting off is quick

**A port isn't waited for.** Its handler is canceled, but it may not stop at once, such as a request that can't be
canceled. It ends on its own then, or with the process. Its event is handled again in any case, as the runner doesn't
hear of an answer anymore.

**The store isn't waited for for long either.** It answers within milliseconds, or is out of reach, and a node that
can't reach it must not wait until it is killed. So a node stops its runners within three seconds, taking back included,
and closes its store within another three. What it couldn't take back costs the event an attempt.

## What a node leaves behind if the store doesn't answer

A statement that was sent can't be canceled. Its driver waits for the answer, as nothing that is sent after it could be
told apart from it otherwise. If the database is gone, there is none. A node finds that out after half a minute, by the
probes of ADR 0066. But if the database never acknowledged the statement, no probe is sent, and it only finds out once
its system gives up sending it again, a quarter of an hour later on Linux. Postgres can be told to give up earlier
(ADR 0067), and Java has no option for that.

So the limit isn't the driver's but the node's. It waits three seconds as it stops its runners, as it gives way because
it lost the runner lock, and as it closes its store. What hasn't ended by then is **left behind**. Nobody waits for it
anymore, and it ends by itself once the store answers, or its connection turns out to be lost.

**It writes nothing that could do harm.** It was canceled, so it takes no further step once it is answered, calls no
port, and its transaction is rolled back. Only if the statement on its way is the one that commits, the transaction is
committed, whenever the database gets to it. That is as if the node had been a little faster. By then, the transaction
has compared the checkpoint, the registration or the entry with what it expected, and holds them locked. So whoever runs
the runners next waits for it, and then finds that they changed (ADR 0024, ADR 0065). In the same way, an append holds
the store-wide lock until it is committed or rolled back. Only keys are written without a transaction. One that is drawn
for somebody new is used by nothing yet, and the key of somebody who is erased was to be destroyed anyway.

**What it had begun stays noted.** If the same node takes the lock again, that counts nothing. If another one does, it
counts as a crash once that one comes across it. If the store answers before, and the node has it open still, it is
taken back after all.

**Its connection is missing from the pool** until it ended. A pool that closes waits for it, as the driver's own one
fails otherwise and leaves every other connection open. But the store doesn't wait for the pool for longer than three
seconds. What is left of it closes afterwards, or with the process.

**A store that was prepared and never opened is the exception.** It drops what it built, however long that takes. Left
behind, it might drop what another node builds by then.

We measured it with a node whose runners always had something to do, as its database was taken off the network:

| | Without the limits | With them |
|---|---|---|
| It stopped its runners in | more than 90 s | 3.0 s |
| It closed its store in | never got there | another 3.0 s |
| It gave way after | 78 s, which was 8 s after the database came back | 29 s, which its probes took to find out |

## Considered

- **Count every attempt as it begins,** and take it off again if it ended well. That needs no second state, but each
  event that is merely being handled would look like one that failed.
- **Ask whether the node is still there,** by a lock of its own or a row that it renews. The runner lock says so
  already, and nothing else is allowed to run the runners.
- **Close the connection of whatever is canceled.** Its statement would fail at once, and nothing would be left behind.
  But the driver opens its sockets itself and has no way to close one from outside. Without waiting a moment for the
  answer, it would also cost a connection each time that anything is canceled.
- **A limit on how long the driver waits for an answer.** It counts for a connection at rest as well, and for a statement
  that takes long for a good reason, such as the one that creates an index.
- **Have a deploy cost an attempt.** An event whose port is slow would be given up after a day with many deploys.
- **Count a crash only after the second one.** An event that takes its process down is rare, and a pause of a second
  costs nothing if it was something else. Most crashes hit events that have nothing to do with them, and those succeed
  on their next attempt.
- **Wait for what runs as the runners stop.** A platform kills a process after some seconds, and a port may take longer
  than that. Then everything would count as crashed.

## Consequences

- **Whatever a killed process was handling fails once,** also what had nothing to do with it. Everything in the
  concurrency window waits for a pause then, a second by default.
- **A process has to be stopped in good order** to spare its events an attempt: it releases its runners and its store.
  That is done at once if the store answers, and takes six seconds at most if it doesn't, beside what the application's
  own resources take. One that is killed at once crashed.
- **A `ZIOApp` waits for what is left behind,** as it does for every fiber before its process ends, unless it sets a
  `gracefulShutdownTimeout`.
- **A takeover that doesn't wait costs an attempt** for what the old version still handles. Its writes are refused, so
  it can neither take anything back nor say that an event is done. After a handover in good order, nothing is left to
  count.
- **`Signal.Automation.Crashed` names the node** and comes right before the signal that says what comes of the failure.
  The class of the error, in the entry and in the status, is `io.taig.grimm.store.Crashed`.
- **Each attempt costs two small transactions,** one as it begins and one as it ends. Before, only the first one of an
  event did, and an attempt that failed again cost one.
- **An event that is handled is done, whatever its entry says by then.** A node that was taken for dead may still
  finish. Then the event isn't tried again, although its crash was counted.
- **Nothing of this is about automations.** `Starts` notes, takes back and judges the attempts of any runner by the keys
  of its entries, and `Crashed` names a runner. What a failure leads to is the automation's.
- **An entry says when its event was first tried only once an attempt failed.** Until then, the attempt that runs is the
  first one.
