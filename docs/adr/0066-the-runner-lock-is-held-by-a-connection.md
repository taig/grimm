# The runner lock is held by a connection

Implements #175. Amends ADR 0012, under which the runner lock is a lease. Amends ADR 0030: taking the lock and reading who holds it no longer bring the node's time, as nothing expires. Amends ADR 0056, under which the lock is taken and renewed in a transaction. Supersedes the last consequence of ADR 0024, which keeps it in a table. Amends ADR 0028, which lists that table among Grimm's own, and ADR 0032, under which taking the lock is an operation of a transaction. Amends ADR 0057 and ADR 0058: a takeover frees no runner lock, and an open store that lost its connection occupies its tenure again. Amended by ADR 0067: a node listens on the connection for appends as well, and stops its runners once it doesn't hear of them anymore. Amended by ADR 0070: who holds the lock also decides whether what another node handled crashed.

The runner lock was a row that its holder renewed every few seconds, and that every node that stood by tried to take as often. A store where nothing happened was written to all the time, for as long as a node ran. If the holder died, nobody ran the runners until the lease expired, and when that was depended on the clocks of two nodes.

Now the **connection** that every node holds beside its pools (ADR 0058) holds the lock as well. On Postgres it is an advisory lock of that session. Postgres frees it once the connection is gone, whether the node closed its store, crashed or was cut off. There is no lease, nothing to renew and no clock to compare, and the table is gone.

- **A node that holds the lock does nothing to keep it.**
- **A node that stands by asks every few seconds,** as `Store.Settings.standby` says, five by default. It never waits in Postgres, as a statement that waits can't be canceled. Asking writes nothing either.
- **A node that never starts the runners never asks,** and so never holds the lock.

The lock still isn't what keeps the data right. A checkpoint only moves from where its writer expects it (ADR 0024), and automations are at least once (ADR 0004). So two nodes may run the runners for a moment, and only repeat work.

## A node that loses its connection stops its runners

The lock is gone with the connection, and another node may have it already. So the node has to hear of it. It listens on the connection, and the driver says at once when Postgres closed it. The runners stop, `Signal.Runner.LockLost` is reported, and the node connects anew and asks for the lock like any other. It goes on once it has it, which is at once if nobody else took it.

A connection can also end without a word, as when a machine or the network between the two is gone. Postgres asks an idle node whether it is still there, and frees its locks after half a minute without an answer (ADR 0058). Now the node asks Postgres the same, as often. Otherwise it would go on running the runners beside the next holder, for as long as its system keeps a dead connection, which may be hours. These probes are the system's own. They don't reach Postgres as statements.

**The connections of the pools are probed as well,** from either side. A statement that waits for a database that is gone fails after half a minute then. And a node that vanishes in the middle of a transaction leaves its locks with Postgres, which would only ask after two hours whether it is still there. Until then, no append would get the store-wide lock, and the next holder's runners would wait for a checkpoint. Now all of that is free after half a minute, along with the runner lock.

**A node gives way within three seconds,** even if it is never answered what a runner asked last (ADR 0070). Then it asks for the lock again, over a new connection.

**It also occupies its tenure again.** ADR 0058 turned that down, because nothing watched the connection of an open store. Now something does, in every node that runs the runners or stands by for them. So after a restart of Postgres, the next deploy waits for those nodes again. A node that only serves asks for nothing on that connection, so it still isn't waited for.

## Each tenure has a runner lock of its own

The lock is named after the schema and the number of the tenure, as the one that says a tenure is occupied. So a new application version never waits for the lock of the one before, and its takeover doesn't have to free anything. It couldn't: only the session that holds an advisory lock can give it up.

A replaced version may hold its own lock for a while. That does no harm, as every write of its runners is refused. Since holding the lock is no write, something else has to tell it that it was replaced:

- **A node that stands by** runs a transaction that does nothing each time it asked, so it finds out within that time, and stops for good.
- **A node that holds the lock** finds out with the next write of a runner. If nothing was appended since the takeover, there is nothing it would write, and nothing it could do wrong.

## The status names the holder

`store.status` shows who holds the lock of the tenure that the store is in, on every node. Nothing stores that, so it has to be asked of Postgres. `pg_locks` knows which connection holds the lock, and `pg_stat_activity` the name of that connection, which every role may read. So a node names its connection after itself, `grimm` and its id. An operator sees in the same way which connections are Grimm's.

A node has one id for as long as it lasts. Until now, it drew one each time its runners were started.

## The port

- `node` is given the id of the node. `Node.runnerLock(tenure)` is a resource: the lock, or nothing if anybody holds it, this node included. Releasing it gives the lock up.
- The lock that was taken says when it is `lost`. So whoever holds it knows that it was just taken, by which node, and when that ends.
- `runnerLockHolder` takes no time anymore. `takeRunnerLock`, `releaseRunnerLock` and `freeRunnerLock` are gone.
- In memory, a node is known by its id as well, and a node that was closed is one whose connection is gone.

We chose this over:

- **A lease with a longer term.** It writes less often, and leaves the runners alone for longer if their holder dies.
- **One lock for the whole store.** A replaced version that hangs would keep the runners of the new one from starting, until somebody stops it. Postgres can end its connection, but only for a role that may do that.
- **A table that names the holder.** It would be written once each time the lock is taken, but nobody would clear it after a crash. Whoever reads it would have to ask for the lock to find out whether it is true.
- **Hearing of a lost connection by asking over it every few seconds.** It works wherever the system's probes don't, but it is the traffic without end that this removes.
- **The holder confirms its tenure every few seconds,** as a node that stands by does. An idle one would find out sooner that it was replaced, which changes nothing but when it says so.

## Consequences

- **A crashed holder is replaced within seconds,** once the next node asks. Before, the lease had to run out. A holder whose machine vanished is replaced after half a minute.
- **A restart of Postgres stops the runners** until it is back, and may hand them to another node.
- **Grimm needs a connection that is its own,** as since ADR 0058. Behind a pooler that shares connections between transactions, the lock would be held by nobody in particular.
- **A node that stands by may be slow to notice that the database vanished.** It asks for the lock every few seconds, and what it sends isn't acknowledged then, which no probe finds out (ADR 0070). So it may stand by for nobody for a quarter of an hour. That only matters if the holder is gone as well.
- **A connection at rest still carries a probe every quarter of a minute,** now from either side, and those of the pools do as well. Neither end runs anything for it. But a platform that puts a process to sleep once it sends nothing may take it for awake.
- **How often a node asks is a setting, `standby`,** in place of `lease`.
- **`runners` that is used twice at once on one store** runs them once. The second use stands by for the first.
- **What names the lock and the connection can never change,** as for the locks of ADR 0058.
- **The timing tests no longer move a clock past a lease.** That the lock goes over is tested on both stores by the conformance suite, and that it goes over with a connection that was cut, on Postgres.
