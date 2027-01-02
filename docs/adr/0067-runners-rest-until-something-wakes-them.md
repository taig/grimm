# Runners rest until something wakes them

Implements #176, part of #170. Amends ADR 0012, which cut `LISTEN` and `NOTIFY`, and ADR 0005, which has `LISTEN` on an
endpoint of its own: Postgres tells of every append again, on the connection that a node holds anyway. Amends ADR 0030:
what runners do once they are at the head is no longer polling. Amends ADR 0058 and ADR 0066: that connection also tells
a node of appends. Extends ADR 0032: a backend's node says so. Amended by ADR 0071: a job rests until its next row is
due.

Every runner looked at the store four times a second once it was at the head, for as long as a node ran them. Each look read the head and a checkpoint, and an automation's what it had set aside as well. So a store where nothing happened was asked many times a second, and a database that could have been suspended never was.

Now a runner that finds nothing to do **rests**, and asks the store for nothing until something wakes it:

- **An append,** by whichever process, an import and an erasure event included.
- **What the runner waits for itself.** An automation rests until the first event it set aside is due. If its port asked to be left alone (ADR 0069), it rests until that time instead, whatever is due. Either way, it rests no longer than until something ends that it still handles, as that may have failed, may have begun a pause, or may have failed the runner itself.
- **An hour,** in case nobody heard of an append. A missed one is then late, but not lost.

What an automation waits for is due by the node's clock, as before (ADR 0030). Someone who follows the store rests in the same way.

**A wait still polls.** `await`, `awaitErasure` and a store that waits to take over look again every `Store.Settings.poll`, which now only concerns them. They wait for a checkpoint, which no append moves, and end after seconds.

## The backend says that something may have been appended

`Backend.Node` has an operation for it, `appended`: a stream that says so each time. It is a **hint and carries no event**. Several appends may be told as one, and it may say so although nothing was appended. Whoever hears it looks at the store, which alone says what is there.

- **It says so at first,** once it would miss nothing from there on. So whoever was cut off looks once after connecting again, and a runner never has to know why.
- **It ends once the node is cut off.** A node that runs the runners loses their lock along with its connection (ADR 0066), stops them, and asks for both again. A follower has no lock. It just asks for the stream again, which connects the node again, or fails as a read does.

A runner asks how often it was told of an append **before** it looks, and rests only until that changes. So what is appended during its last look isn't missed: it looks once more.

The memory store answers from the process: its head moved.

## On Postgres, an append notifies

The statement that inserts the events also sends `NOTIFY`, so it needs no round trip of its own, and none is added while the store-wide lock is held. Postgres sends it as the transaction commits, and not at all if it doesn't. An append that inserts nothing says nothing.

**Nodes listen on the connection they hold already** for their locks (ADR 0058). They listened there before, to a channel nobody ever notified, only to hear that the connection was gone (ADR 0066). Now that is one and the same. It starts listening before it is used for anything, so no node ever believes to hear of appends and doesn't.

**The channel is the name of the schema.** Stores that share a database have a schema each, so none wakes the runners of another one. A channel's name may have 63 bytes, which is what a schema's may have, so there is no room for a prefix. The name can't change in a later release, as nodes of two of them run beside each other during a deploy.

**Every node listens, whether it runs the runners or not.** One that only serves, or stands by, receives a message of a few bytes per append and does nothing with it. Listening only while somebody rests would save that, but the node would have to start and stop it on a connection that also takes its locks, and it has to listen to something all the time to hear that the connection is gone.

**A node that vanished is still noticed within half a minute.** Postgres asks a node at rest whether it is still there (ADR 0058). But its system doesn't ask while the node hasn't acknowledged what it was sent last, and a notification is sent. So the first append after a node vanished kept its connection, and the runner lock with it (ADR 0066), for the quarter of an hour in which Linux sends such a message again and again. Now Postgres also takes a connection for lost once what it sent isn't acknowledged for half a minute (`tcp_user_timeout`). We measured it with two nodes, one of which was taken off the network: the other one took the lock after 34 seconds, whether something was appended each second or nothing at all. Before, it waited for 16 minutes once anything was appended. Where a system doesn't know this setting, Postgres logs that, and goes on.

## What an append costs with `NOTIFY`

Within one store, about a seventh of a millisecond, or one part in twenty. Measured with the load of `PostgresLoadTest`, appends of one to three events from 16 fibers, and from a single one. The machine was busy, and whole runs of that test differed by a factor of ten, with `NOTIFY` or without. So the two took turns in short bursts on the same store, and what counts is the difference within each pair. Four runs, two of them with a database that syncs each commit to its disk, in milliseconds per append to a store:

| Load | Pairs per run | Without, median of each run | Difference, median of each run | Its middle half, over all runs |
|---|---|---|---|---|
| one fiber | 1000 | 2.8 to 11.0 | 0.05, 0.14, 0.15, 0.18 | -1.1 to 1.2 |
| 16 fibers | 200 | 2.8 to 3.9 | 0.06, 0.12, 0.13, 0.22 | -0.2 to 0.7 |
| 8 stores, 2 fibers each, synced | 150 | 6.1 and 6.9 | 1.19, 1.37 | 1.0 to 1.9 |
| the same, not synced | 150 | 6.6 and 10.4 | 0.57, 0.80 | -1.4 to 3.0 |

The last two show what Postgres makes of it. It writes the notifications of all databases of a server into one queue. A transaction that sends one takes a lock on that queue right before it commits, and holds it until it has. So **the commits of stores that share a server wait for each other**, which they didn't before. Within one store nothing changes, as its appends already commit one after the other. If many busy stores have to share a server whose disk takes long to sync, that is what to look at first.

## We considered

- **Sending the events, or their position, along.** Then the payload, which Postgres limits to 8000 bytes, would be a second way to read the store. A runner has to read after its checkpoint anyway, as it may have missed something.
- **Asking less often the longer nothing happens.** It needs nothing of the backend, but an event after a quiet night would wait for as long as the last pause, and a store at rest is still asked all the time.
- **Another operation that waits for the next append,** in place of a stream. What is appended between two calls would be missed, or the call would have to name a position and ask for the head first, which is polling again.
- **A column that says when to look again,** in the table of a runner, for what is due. An automation's entries and its registration say it already (ADR 0065, ADR 0069), and each runner knows best what it waits for.
- **Waking the waits as well.** They wait for a checkpoint. It would take a second notification with each step of a runner.
- **A limit on how often appends wake the runners.** They looked four times a second at most, and under a steady stream of appends they now look after each one. But they go on until nothing is left to do, and whatever is appended meanwhile wakes them once. So they rest and wake less often the busier they are, and a limit would only delay the first event.

## Consequences

- **A read model follows an append at once,** not within a quarter of a second.
- **A store at rest is asked for nothing** by the node that runs the runners, but for one look an hour. Nodes that stand by still ask for the lock every few seconds (ADR 0066).
- **The erasure runner wakes nobody.** It changes rows without an append. Should shredding a value put a row on a job's list, the job finds it with the next append, or within the hour.
- **The hour isn't a setting.** It only matters once something is wrong, and every runner that waits for anything names it itself.
- **Earlier releases of Grimm don't notify.** As long as a node of one still appends, runners find its events with the next append that does, or within the hour.
- **A replaced node that holds its runner lock may rest for long** before it notices. It notices with the next append, which wakes it, and until then it does nothing.
- **A runner says what it rests until,** `Rest`: when the next thing is due that it knows of, and what ends once something of its own changed. So another kind of runner names its own.
- **Grimm needs a connection that is its own,** as since ADR 0058. Behind a pooler that shares connections between transactions, a node would hear of nothing, and look once an hour.
- **The timing tests hold when runners look,** on the memory store under the test clock. That an append wakes the runners of another process is tested on Postgres.
