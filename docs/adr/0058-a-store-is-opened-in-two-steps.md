# A store is opened in two steps, and waits for the version before to let go

Implements #147. Amends ADR 0057, under which a start builds and takes over in one go, and drops what it built if the takeover fails. Amends ADR 0056, under which another version is replaced while it still serves. Amends ADR 0005: every node holds one connection besides its pools. Amends ADR 0032: a backend knows its nodes, by which of them builds, for which application version, and which have a store open. Amended by ADR 0059, under which `prepare` builds nothing if Grimm's own tables have to be migrated first: then `open` migrates, builds and takes over. Amended by ADR 0066, under which the same connection holds the runner lock, and a node with runners notices that it lost the connection and occupies its tenure again. Every connection of a node is probed by then, not only this one. `pg_locks` is read after all, but only to name the holder of the runner lock in the status. Amended by ADR 0067, under which the same connection tells the node of every append.

A new version builds beside the running one and takes the store over in one transaction (ADR 0057). That takes the build out of the downtime, but not the takeover: from then on, the old nodes are refused every write, and they still get requests. No order of steps outside of Grimm avoids it. The new version can't report healthy before it holds the store, and what routes the requests only sends them to a version that is healthy.

So opening a store is two steps, and the application reports healthy between them.

- **`Store.prepare` builds,** beside the running version, and checks everything that can be checked. If it fails, nothing has happened to the running version. If what it prepared is released without having been opened, what it built is dropped.
- **`Prepared.open` waits for the running version to let go, and then takes the store over.** Requests that arrive meanwhile are the application's to hold. What the running version still appends is folded while it waits, so the takeover has little left to do.

`Store.apply` stays, and is both steps in a row. A node whose application version holds the store already is prepared and opened at once.

#147 reports a trial of this order, made before it was implemented here: with 196,000 events on Postgres 18 and eight clients that wrote all the time, nobody was served for 0.3 s from the moment the old version stopped taking requests, and the longest request took 0.4 s.

## A tenure is occupied for as long as a store of it is open

A node that opened a store **occupies** the tenure it was opened in, until the store is closed. The tenure is **vacated** once no node occupies it. That is what `open` waits for.

On Postgres this is an advisory lock that the nodes in one tenure share. A session holds it, on a connection of its own, so Postgres frees it however the process ends. It is the last thing a closing store gives up, after its runners stopped and its last command ended.

- **The lock is named after the schema and the number of the tenure.** One lock for the whole store couldn't tell the running version's nodes from the new one's. The application version's fingerprint wouldn't do either, because after a rollback the nodes of the first deploy, which may never have been stopped, have the same one.
- **Nobody waits for a node that waits.** `open` never asks for the lock in a way that queues, as every node of the running version that starts meanwhile would have to queue behind it. It tries to take the lock alone every tenth of a second, and gives it up in the same statement. So a node of the running version still opens at once, and is waited for like the others.

## The lock tells when, and the number decides

`open` waits no longer than `Store.Settings.handover`, a minute by default, and then takes over anyway. A process that hangs, or that nobody stops, can't hold up a deploy for good. What keeps the data right is the number of the tenure (ADR 0056): whatever the old version writes after the takeover is refused, whether it let go or not.

So the lock may be wrong at any time without harm. A node that loses that connection while it has a store open goes on serving, and is only not waited for. `Signal.Startup.Waiting` says that a store waits, and `Signal.Startup.TakenOver` says that it took over, and whether the version before had vacated the store.

## One node builds, and the others count as prepared

The node that has the right to build keeps it from `prepare` until it took the store over, or until it is released or dies. The other nodes of its version check what they can by reading and count as prepared at once. When they are opened, they wait for the right to build. By the time they get it, the first one mostly took the store over, and they join its tenure. If it died instead, or was released, one of them builds, waits for the running version and takes over.

**A node of yet another version doesn't count.** It builds other read models. If it is stuck, a node of the next version would report healthy with nothing built. The running version would be stopped, and nobody would serve until everything is built. So `prepare` waits until that node took the store over, was released or is gone, and reports that as `Signal.Startup.Blocked`. It can be cancelled, and holds up nobody. When its turn comes, it looks again at which version holds the store, and builds beside that one.

**A prepared store takes over only from the tenure it was prepared beside.** If yet another version took the store over since, opening it is refused as `Defect.Overtaken`. Hours may pass between the two steps, and a node that was forgotten in between must not take the store back from a version that was deployed after it.

**A takeover that fails keeps what was built.** ADR 0057 drops it, because the running version goes on, and a start that is worth repeating is worth repeating from the start. But by now the running version may be gone, and nobody is served until a new build is done, while the reason was a query that read a view for some seconds too long. So `open` can be called again on the same prepared store, and only folds what was appended since. What it built is dropped once it is released.

**`open` can't be cancelled anymore once it took the store over.** What follows is that the node occupies the new tenure and gives up the right to build. If it were cancelled in between, the other nodes of its version would wait for that right for good.

## A node that lost its connection goes on

A node that is prepared may wait for hours until it is opened, and a restart of Postgres takes the connection of every node at once. So a node that isn't opened yet gets a new connection as soon as it asks for something again. That one holds nothing of what it held before.

So a node that has built asks for the right to build again before it takes the store over, and then goes by what is stored:

- **If everything it built is still there, it goes on.** It folds what was appended since, and finishes what another node may have begun anew in the meantime.
- **If another node dropped some of it, it builds anew.**
- **If another node has the right by then, it waits for that one** and joins its tenure, like any other node.

If another node gets the right first, it doesn't go on with what is stored, but builds anew. It can't tell whether its own code built that. A build that never became current isn't held to its fingerprint (ADR 0057), and no fingerprint knows what a handler does.

**A takeover creates the indexes that are missing.** The connection may also be lost right before the takeover, when it is too late to ask who builds. The takeover goes by what is stored as well, so it finds the read models that another node began anew and finishes them. That holds up appends for longer, but it is right, and it takes a lost connection at the wrong moment. The other node then has nothing left to build, and joins the tenure.

## The port

- `node` is what a node of an application version holds beside its transactions, in place of `building`: the right to build, which it takes, waits for and gives up, and the tenure it occupies. All of it ends with the node. If its connection is gone, the backend gives it a new one, without a word.
- Whoever asks for the right to build learns who has it: this node, another one of its version, or one of another version. A node that waits says which of these ends the wait.
- On Postgres, the right to build is one advisory lock for the whole store. The node that has it takes a second one, which is named after the schema and the fingerprint of its version. Another node shares the second one for one statement, and if it can, no node of its own version builds. The builder takes the two one after the other, so a node that finds another version building asks once more before it believes it.
- The number of a tenure is a type of its own, `TenureNumber`.
- `occupied` and `vacated` ask for the others, on any connection.
- Waiting takes no clock behind the port, as before. Only the limit goes by the clock, which is the effect's. So a test that runs on a test clock opens the next version at once if it closes the one before, and lets the limit pass by moving its clock.

## Alternatives

- **One step, with a callback once everything is built.** The application would report healthy from inside of what it waits for, and a prepared store couldn't be given up or tried again.
- **Waiting without a limit,** or refusing to start once it has passed. Either lets one process that nobody stops prevent every deploy.
- **The new version tells the old one to stop.** The old one would have to know where its requests go from there, which only the platform does. The platform already stops it.
- **A lease that every open store renews.** It would tell a dead node only after the lease ran out, and depend on clocks. Postgres notices the end of a process at once.
- **The other nodes are only prepared once the first one has built.** Their health would say more, but every one of them would have to be given as much time as the build takes. The lock says that a node has the right to build, not how far it is.
- **Refuse to prepare while another version builds,** instead of waiting. It would have to be started again and again, until that one is done.
- **A right to build for each version,** so that two of them build at once. A build begins by dropping whatever isn't current, and can't tell what a dead node left behind from what another version is building.
- **Another node goes on with what a lost one built.** It would have to know that its own code built it, and from where on erasures have to be repeated, which only the node that built knows. Keeping both with the build is what ADR 0057 turned down.
- **The other nodes help to build.** Read models could be shared out between them. It takes a lock for each, and an order to take over in.
- **Occupying a tenure again once an open store lost its connection,** as after a restart of Postgres. It asks for nothing on that connection anymore, so something would have to watch the connection in every node for as long as it runs. Without it, the next deploy refuses some writes of the old nodes, as every deploy did before this.
- **Reading `pg_locks` instead of trying the lock.** It has to know how Postgres shows a lock, and looks through every lock of the server each time.
- **`open` tries a failed takeover again on its own.** Every attempt holds up the appends of a running version that didn't let go. Only the application knows how long it would rather wait.

## Consequences

- **A deploy refuses no request** if the platform stops the old nodes once the new ones are healthy, the old ones end the requests they have before they close their store, and the new ones hold theirs until the store is open.
- **Every node needs one connection more** for as long as it has a store open or prepared. ADR 0057 needed it only during a build.
- **An application that opens in one step waits out the limit,** if its old nodes are stopped only once it serves. It takes over a minute later than before, and the old nodes are refused then as before. It opens in two steps, or sets `handover` to zero.
- **A healthy node doesn't say that the read models are built,** unless it is the one that builds. A platform that starts every new node at once and stops an old one for each has its requests wait for the build. So the guide says to start one new node first.
- **A node that is prepared and never opened holds up the others of its version** once they are opened, and those of every other new version as they are prepared, as it keeps the right to build. It has to be opened or released.
- **Of two new versions that start at once, one builds first.** The other one waits until the first took the store over, and then builds beside it and takes over from it in turn.
- **If Postgres is restarted between the two steps, a build may be repeated,** if another node than the one that built is opened first. Nobody serves meanwhile if the running version was stopped by then.
- **A node that vanishes with its machine,** without closing its connection, is noticed by Postgres after half a minute.
- **These locks need a session.** Behind a pooler that shares connections between transactions, such as PgBouncer in transaction mode, they stay behind on a connection that somebody else gets next. Grimm needs a direct connection, or a pooler that keeps sessions apart.
- **What names the locks can never change,** as nodes of two releases of Grimm have to agree on it. The nodes of a release before this one occupy nothing, so the first deploy with it doesn't wait for them.
- **Grimm's own migrations still run in `prepare`.** A migration that the running version can't live with is #148.
