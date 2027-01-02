# A store is held by one application version at a time

Implements #145. Amends ADR 0010, which leaves it to the operator to keep two versions of an application apart. Amends ADR 0031 and ADR 0032, under which a backend registers, swaps and replaces outside a transaction, and ADR 0030, under which it takes the runner lock outside one. Amends ADR 0026, under which the erasure runner destroys a key outside any transaction, and ADR 0044 and ADR 0048, under which an empty registry says that a store was never opened, and a start waits for an import as it registers. Amends ADR 0045, whose statements per append are one more. Builds on the taggings of ADR 0048. Amended by ADR 0057, under which a takeover comes last: a new version first builds beside the one that holds the store, then registers everything and begins its tenure in one transaction, so no start fails after its takeover. It waits for the writes that run no longer than an append would, and for an import as long as that takes. Amended by ADR 0058, under which a node occupies the tenure it opened its store in, and another version waits for that to end before it takes the store over. It takes over only from the tenure it was prepared beside, and of two versions that start at once, one only builds once the other one took the store over. Amended by ADR 0059, under which Grimm's own migrations no longer run before the takeover, but in a transaction that ends the tenure of the version before. Amended by ADR 0066, under which the runner lock is held by a connection, and neither taken nor renewed in a transaction: a node that holds it finds out that it was replaced with its next write, and one that stands by with a transaction that does nothing. Amended by ADR 0071, under which the hash covers the names of the jobs as well, and nodes may differ in what those do.

A store is only correct while every node that writes to it agrees on what it holds (ADR 0010). Nothing kept two versions apart. An old node that still ran beside a new one appended events that the new inline read models never saw, because each append folds its events into the read models of its own node. In a trial, 334 changes were lost that way during one deploy.

Now a store knows which **application version** holds it, and since when: its **tenure**. It keeps the tenure's number and a hash of that version.

- **The hash covers what two nodes have to agree on:** every event type with its version, schema and tagging, the schema of the metadata, every read model version with its fingerprint and its delivery, the names of the automations, what is erased, and the version of Grimm's own tables. The order they are declared in doesn't matter. Nobody has to tell Grimm which release it runs.
- **Nodes with the same hash share the store.** They may differ in anything else, such as commands, constraints, what automations do and settings.
- **A node with another hash takes the store over when it starts.** It begins the next tenure before it registers or builds anything. A start that is refused as `Defect.Retagged` or `Defect.Unversioned` is refused before that, and leaves the store to the version that holds it.
- **Every write first compares the number** of the tenure its store was opened in with the one the store is in now, in the transaction that writes. If they differ, it is refused as `Defect.Replaced`, and nothing is written.
- **The runners of a replaced version stop for good** and release their lock, instead of backing off. `Signal.Tenure.Replaced` tells the application once.

The number is what Martin Kleppmann calls a [fencing token](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html). A lock alone can't stop a process that was paused while it held the lock and writes later. The hash alone can't either: a rollback brings the hash of an earlier version back, and with it every old node of that version that still runs.

## A takeover waits for the writes that run

A write that compared the number before a takeover and commits after it would be lost to the new version like before. So a takeover waits for every transaction that has read the tenure, and those that start meanwhile wait for the takeover. What the old version commits, it commits before the new one looks at the store, and builds on it. Everything after that is refused.

On Postgres, the tenure is one row. An appending transaction only reads it, because a takeover takes the store-wide lock as well. Any other transaction shares an advisory lock that a takeover takes alone, and reads the row in the next statement, so that it sees what a takeover it waited for has committed. That only holds at the isolation level `READ COMMITTED`, so Grimm's connections set it, whatever the database's default is. In memory, every transaction waits for every other one anyway.

A start judges the taggings before it takes any lock, because that may read every event of an event type (ADR 0048). Within the takeover it only judges the events appended since. If a read model version, a tagging or the first event of an event type was stored in between, as by an import that the takeover waited for, it starts over.

## The rule is written once

`Tenured` wraps the backend of an open store and compares the number at the start of every transaction. Neither a backend nor the code that writes has to compare anything. Only the runners know the refusal, because they stop instead of trying again. For that, everything a backend writes has to be written in a transaction: `register`, `swap`, `replace` and `takeRunnerLock` moved from the port into `Backend.Transaction`. What a transaction offers besides is `tenure`, and `takingOver` runs one that can `begin` the next. Releasing the runner lock stays outside, because a replaced version has to be able to give it up.

A key store is no part of a transaction, and a key that was destroyed is gone. So the erasure runner destroys keys while it holds a transaction open, which a replaced version is refused.

## Alternatives

- **The operator names the release,** as a number in the settings. It could be forgotten or repeated, and it says nothing about whether two releases can share a store.
- **Only the hash.** After a rollback, the old nodes of the earlier version could write again. They would be harmless, as they agree with the new ones, but a start couldn't tell a version that came back from one that never left, and nothing would order the takeovers.
- **A lease that the version renews,** like the runner lock. Every write would depend on clocks, and a paused process could still write after its lease ran out.
- **Refusing the start of another version while the old one runs.** Nothing tells a node that runs from one that crashed but for a lease, and a new release would wait for it. The newer start wins instead, because it is the one the operator just asked for.
- **`SELECT … FOR SHARE` on the row instead of an advisory lock.** Transactions that share the row one after another may hold off a takeover for as long as they overlap. A takeover that waits for an advisory lock has those that ask for it later wait behind it.
- **Refusing reads as well.** Each read would cost a transaction. A read of a replaced version returns what the store holds, or fails because its read model is gone.

## Consequences

- **Old and new nodes may run at once.** The old ones lose every write from the takeover on, not only once they are stopped. A deploy still has downtime until the new version is built (ADR 0010).
- **A replaced process must not be started again.** To the store, that is another version that starts, so it takes the store back. Whatever restarts processes on its own has to be kept from it.
- **A start can fail after its takeover,** as `Defect.InUse` or `Defect.Unfoldable`. The version before it is refused by then, and has to be started again to go on.
- **Grimm's own migrations run before the takeover,** when the backend is opened. They are forward-only, and a node of an older Grimm that still runs is replaced a moment later.
- **The metadata's schema is covered, which #145 doesn't list.** An event whose metadata a version can't read stops its runners, as one whose data it can't read does.
- **What only reads differently is not covered,** such as the reader of an event type's older version. Two nodes that differ in it still write the same.
- **What a projection's handlers compute can't be covered,** because code has no hash. Two nodes that differ in it would write different rows to one read model, so such a change needs a new version of the read model by hand, as before. That makes another application version.
- **Changing a read model's delivery is a takeover.** A node that delivers inline and one that doesn't can't share the read model.
- **A command that is rejected or emits nothing is answered** by a replaced version, on what it read. It writes nothing that could be refused.
- **A read that fails asks whether the store was taken over.** A replaced version may fail to read what the new one wrote, such as an event at a version it doesn't know. A command or a runner that fails then runs a transaction that does nothing, so it ends as `Defect.Replaced`, and the application is told.
- **A refused command may leave a key behind** for a data subject the store didn't know, as a command that lost a race does. The next event about that subject uses it.
- **A port may be called for nothing.** An automation of a replaced version calls its port before the command it issues is refused, and the new version handles the event again (ADR 0004).
- **One statement more per append,** and two more for any other transaction. Moving an automation's checkpoint and renewing the runner lock were one statement each, and are a transaction now.
- **A store from before this change has no tenure.** The next start begins the first one. The old nodes don't compare anything yet, so they have to be stopped first that one time.
- **An import is refused once a tenure began,** even if the start that began it registered nothing. A start that waited for an import judges its taggings before it registers anything, so one that is refused leaves the store unopened.
