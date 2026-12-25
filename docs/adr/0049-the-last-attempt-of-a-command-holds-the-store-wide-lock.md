# The last attempt of a command holds the store-wide lock

Implements #129. Amends #11, under which a command that has no retries left answers with a `Conflict`, #19 and #104, under which an automation can list a `Conflict` among what it drops and stops at one it doesn't list, ADR 0033, under which an automation drops a conflict as it drops a rejection, and ADR 0034, under which a command's append condition holds what every read step selects: the last attempt appends without a condition.

A command reads and decides without the store-wide lock, and appends on the condition that nothing it read has changed since. If something has, it reads and decides again. When many callers change the same thing at once, one of them can lose that race on every attempt it has. It then ended in a `Conflict`, which says only that others were faster, not whether the command is allowed. In a trial, five callers at once lost 23 of 48 changes that way.

Now the last attempt takes the store-wide lock before it reads, and holds it until it has appended. Every append needs that lock, so nothing the attempt read can change, and it appends without a condition. The same trial lost none of 50 changes. `Conflict` is gone from what `execute` answers and from what a step of an automation leads to: a command is accepted or rejected, and a rejection names a reason from the domain.

The attempts before the last still read without the lock. Most commands don't meet: they read different things, and their first attempt succeeds. If every attempt held the lock, all of them would wait while each one reads. As it is, only a command that has lost every race before pays for certainty, and the others wait for it only then.

How many attempts come before the last stays a setting, `Store.Settings.retries`, which is three by default. Without retries, the first attempt is the last, so every command holds the lock while it reads.

We considered and rejected:

- **More retries, or a pause between them.** A lost race becomes rarer but stays possible, so every caller still has to handle a `Conflict`, and nothing says how many retries are enough.
- **Every attempt under the lock.** It is simpler and never decides twice, but it makes unrelated commands wait for each other's reads. Whoever wants it sets `retries` to 0.
- **A lock for each thing a command reads.** Commands that don't meet would never wait for each other. But a command finds out what it reads step by step (ADR 0034), and the guard of a constraint adds the holders it finds (ADR 0016). So the locks can't be taken up front in one order, and two commands could each wait for the other.
- **Leaving it to the caller.** An application could answer a `Conflict` by asking the user to try again, as the sample did. The user would run into the same race, for a reason that has nothing to do with what they asked for.

## Consequences

- **The rejection is the one that applies.** Whoever comes second is decided on what the first one appended, so they hear that the session is full, not that they were too slow. What only the guard of a constraint reads is read under the lock as well.
- **A last attempt holds up every other append while it reads and decides.** Reading 1,000 events took about 7 ms in the trial. A command that reads a long history and often loses its races is therefore expensive for the whole store.
- **It shows in the signals.** `Signal.Command.Retried` with an `attempt` equal to `retries` says that the next attempt holds the lock.
- **The lock is held even if nothing is appended.** The last attempt can't know before it decides whether the command will be refused or emit nothing.
- **The reads go through the connection that holds the lock.** Otherwise a last attempt would wait for a connection of the pool while the commands that have them all wait for its lock. Personal values are read through the key store's own pool (ADR 0005), and so are the keys that encrypt what the command emits.
- **A command that waits for the lock keeps its connection,** as a waiting append always has. Last attempts hold the lock for longer than appends do, so more commands may wait at once, and on Postgres enough of them leave no connection of the store's pool for other reads.
- **A lock that isn't free in time still fails the command,** as a `Defect.LockTimeout`, which isn't tried again. The time spent waiting for the lock now comes before the last attempt reads, not after.
- **`Backend.Conflict` stays.** It is how a backend tells the store that an append condition matched, and it no longer leaves the store. The port didn't change: an appending transaction could already read the head and the events.
- **An automation lists only rejections in `drops`.** Its command has the same last attempt, so it no longer stops at an event because it lost a race.
