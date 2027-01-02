# Operating a store

How to import a history into a Grimm store on Postgres, how to deploy, roll back, size and watch one, and what to do when
something is wrong. Grimm v0 lets one application version write to a store at a time (ADR 0056), and much of what follows
comes from that.

## When something is wrong

Ask any node for `store.status`, and look at the signals that the nodes reported. A store reports them to the handler
that you give it, `Store(model, factory, signals = …)`, and to nobody if you give it none, so write them down there.

| What you see | Where to go on |
| --- | --- |
| A node doesn't open its store | [When a start fails](#when-a-start-fails), or [is refused for changed tags](#when-a-start-is-refused-for-changed-tags). For the first node after an import, [When an import fails](#when-an-import-fails) |
| A node waits before it opens its store | [How long a new node waits for the old ones](#how-long-a-new-node-waits-for-the-old-ones) |
| `Signal.Tenure.Replaced`, or commands fail as `Defect.Replaced` | [When a version was replaced](#when-a-version-was-replaced) |
| Nothing happens in the background, and the status names no `runnerLock` | [Which process runs the runners](#which-process-runs-the-runners) |
| The status shows `BackingOff` or `BackingOffAt`, or `store.await` ends in a `Timeout` | [When a runner backs off](#when-a-runner-backs-off) |
| An event or a row is set aside with many `failures`, was given up, or can't even be given up (`Signal.Job.GivingUpFailed`) | [When something keeps failing](#when-something-keeps-failing) |
| The status shows `Paused` | [When a provider is out of reach or wants to be left alone](#when-a-provider-is-out-of-reach-or-wants-to-be-left-alone) |
| The status lists something as `crashed`, or a process was killed | [When a process crashes](#when-a-process-crashes) |
| More and more is waiting | [What the status shows](#what-the-status-shows) |
| Commands are slow or fail as `Defect.LockTimeout` | [Commands that change the same thing at once](#commands-that-change-the-same-thing-at-once) |
| A lookup is slow | [Lookups](#lookups) |
| Postgres refuses connections | [Sizing the database's connection limit](#sizing-the-databases-connection-limit) |
| A `StatementFailure` | [Finding out why a statement failed](#finding-out-why-a-statement-failed) |
| The database or a process never comes to rest | [What keeps a process from resting](#what-keeps-a-process-from-resting) |

Most of what goes wrong solves itself, as everything is tried again. **Raise an alert for what doesn't:**

- `Signal.Job.GivingUpFailed`, as a job can neither do its work for a row nor give it up
- an event or a row with more `failures` than a short outage explains, and many of them at once
- an automation or a job that pauses again and again without a `Signal.Runner.Unpaused` in between, as its provider may
  have blocked you
- `Signal.Automation.Crashed` or `Signal.Job.Crashed` for the same event or row again, as that is most likely what
  brings the process down
- a runner that backs off for minutes
- an automation whose `progress.oldestPending`, or a job whose `backlog.due.first`, is older than you can accept. How
  old that is differs from one to the next, while a number of rows that is fine for one job is too much for another
- a `runnerLock` that nobody holds for longer than a deploy takes
- `Signal.Tenure.Replaced` on a node that should serve

## Importing a history

An application that moves onto Grimm brings its old data over as events, before it opens the store for the first time
(ADR 0044). Each event brings the time it really happened and its own metadata, and nothing reacts to any of them: no
command is executed, no constraint is checked, and no automation runs. Only a job finds what the history leaves open,
once the runners run (see [What a new one starts with](#what-a-new-one-starts-with)).

```scala
// `members` streams the rows of the old database, in the order the events are to have
val history: Stream[IO, List[Import.Of[model.type]]] = members
  .map(member => Imported(joined(Joined(member.id)), recorded = member.created, metadata = Author(member.creator)))
  .chunkN(1000)
  .map(_.toList)

// The day the old application went live
val since = Instant.parse("2015-01-01T00:00:00Z")

Import(model, PostgresBackend.factory[IO](config), since)(history)
```

1. **Rehearse it.** Import into a schema of its own, open a store on it, and compare its read models with the old data.
   This also shows how long the import and the build take. Drop that schema afterwards.
2. **Stop whatever writes the old data.** What it writes after the import read it is missing from the history, and can't
   be imported later.
3. **Run the import, with the code that will open the store.** `config` names a schema that no store was opened on. The
   import creates it with its tables. A store that holds events or was opened before is refused as `Defect.Unimportable`.
   Whatever opens the store afterwards has to declare the tags that the import gave the events (see
   [When a start is refused for changed tags](#when-a-start-is-refused-for-changed-tags)).
4. **Start the nodes once the import succeeded,** as for any deploy. The first one builds every read model from the
   history and registers every automation after it. Don't start one earlier: it waits until the import ends, but if the
   import fails, the node opens the empty store, which then takes no import any more.

The events are ordered as the stream gives them, whatever their times are. Only one batch is in memory at a time.

An event recorded before `since` or in the future fails the import as `Defect.Untimely`, which names its event type and
its time. Such a date often stands for a missing one, like `1970-01-01` or `9999-12-31`. Decide what each of them means
where you map the old rows, for example by taking the date of the row's last change instead. A wrong date between `since`
and now isn't noticed, so choose `since` as late as the history allows.

A person whose data the old application erased already has no value left to import: write it as `Shredded`. An erasure
event in the history erases its subject once the runners run, along with whatever the history recorded about them after
it. The old database keeps its plaintext until you delete it.

### When an import fails

**An import that fails halfway leaves no event behind.** All of its batches are one transaction, so it doesn't matter
whether an event was refused, the old database was gone or the process was killed. Fix the cause and run the import
again, from the start and on the same schema, as long as no node was started. What stays is the schema with its empty
tables, and the keys of the data subjects the import got to, which the next one uses.

- `Defect.LockTimeout` means that something else holds the store: most likely another import is still running.
- If Postgres has an `idle_in_transaction_session_timeout`, as a deploy
  [is better off with](#when-a-start-fails), it ends an import whose stream takes longer than that between two batches.
- Postgres can't vacuum rows that died after the import began, in the whole database, until it ends. If other
  applications write a lot to that database, import while they are quiet.

**If a node was started before the import succeeded,** it opened the empty store, and the next import is refused as
`Defect.Unimportable`: the store was opened before. Stop every node, drop the schema as shown below and import again.

**An import that succeeded with the wrong history can't be repeated on the same store,** and neither can one whose
history the read models can't fold, which the first node to start reports as `Defect.Unfoldable`. As long as the store
has no events of its own yet, stop every node, drop the schema and import again:

```sql
DROP SCHEMA grimm CASCADE;
```

This deletes every event and every key in the store. Once the store has taken events of its own, they would be lost with
it, so correct the history with new events instead.

## Deploying

A release that only changes commands, constraints or what automations and jobs do shares the store with the nodes of the
release before, so replace them one by one, without downtime. Grimm can't see that the handlers of a projection compute
something else: give its read model a new version, or old and new nodes write different rows to the same one.

One that changes anything else about the event model is another **application version**: an event type, its schema or
tags, the metadata, a read model, the name of an automation or of a job, or what is erased. Its nodes open the store in
two steps:

- **`Store.prepare` builds** the new read models while the old nodes go on, however long that takes (ADR 0057).
- **`open` waits until every old node closed its store,** and then takes the store over in one transaction (ADR 0058).
  From then on every write of an old node is refused as `Defect.Replaced`.

Have the application report healthy between the two. The old nodes are stopped then, and no request fails: those that
reach a new node before its store is open wait for it.

```scala
for
  opened <- Deferred[IO, Store[IO, model.type]]
  _ <- Store
    .prepare(model, factory)
    .use: prepared =>
      // Healthy as soon as it serves. Every request first waits for the store
      serve(opened.get).both(prepared.open.flatMap(opened.complete))
yield ()
```

A node whose application version holds the store already, such as one that restarts, is prepared and opened at once.

A release with a Grimm that changed its own tables is another application version as well, even if nothing else changed. It
is deployed by the same steps, but nothing is built before the old nodes stopped (ADR 0059), so read
[Deploying a release of Grimm that migrates](#deploying-a-release-of-grimm-that-migrates) first.

> **The first deploy of a Grimm that keeps versions apart** needs all old nodes stopped before the first new one starts,
> and all of them released from the store. A node of an older Grimm doesn't notice that it was replaced: what it appends
> is missing from the new read models for good.

1. **Make sure that a replaced process isn't started again.** To the store, an old node that restarts after the takeover is
   another version that starts, so it builds and takes the store back, and the new nodes are refused. Have old nodes
   report the signal and stop serving, as [below](#when-a-version-was-replaced), and don't leave a mix of old and new
   nodes running. An old node that restarts before the takeover does no harm. It opens at once, and is waited for like the
   others.
2. **Give the new nodes time and room.** Preparing the store takes as long as the build, and a node that is killed
   meanwhile, such as by a probe that expects it to be healthy sooner, starts over from nothing. The database needs room
   for the old and the new version of each read model at once, and has the build's load beside its own.
3. **Start one new node, and leave the old ones running.** Preparing the store does everything that the old nodes needn't
   notice:
   - It refuses an event type whose tags changed, as `Defect.Retagged`, if the store holds an event of it. See
     [When a start is refused for changed tags](#when-a-start-is-refused-for-changed-tags).
   - It refuses a read model whose declaration changed without a new version, as `Defect.Unversioned`.
   - It refuses to replace a view or a table that your own database objects depend on, as `Defect.InUse`, naming them.
     Grimm never drops them for you.
   - It builds every read model version that is new, folding every event that version handles. Each batch is reported as
     `Signal.Startup.BuildProgress`.

   If it reports `Signal.Startup.Blocked` instead, a node of yet another version was prepared before and has the right to
   build, such as one of a deploy that was given up. It waits until that one opened its store or is gone, so stop that one.
4. **Start the other new nodes once the first one is healthy.** One node at a time builds. The others don't wait for it to
   report healthy, but their stores open after its. So if all of them start at once, the old nodes may be stopped while
   the first one still builds, and requests wait for as long as that takes.
5. **Stop the old nodes, all of them soon after each other.** Each ends the requests it has, takes no new ones, and closes
   its store. The new nodes serve once the last one did, so a request that reaches one before waits until then. As the
   last old node closes its store, the first new one takes it over, in one transaction that usually takes less than a
   second:
   - It folds what the old nodes appended since.
   - It makes each declared version current: its view now shows the new version, and the version it replaces is
     dropped.
   - It registers every automation that is new at the head, so it handles only events appended from now on, and
     forgets every automation the new code no longer declares, with the events it set aside.
   - It registers every new job, which [starts with what is open](#what-a-new-one-starts-with), and forgets every job
     the new code no longer declares, with what it knows of the rows that failed.
   - It ends the old version's hold on the store.

An event that an automation was handling when its node stopped is handled again right after the deploy, and so is a row
that a job was working on, so either may [call its port again](#what-both-have-to-bear). What was set aside before stays
so, and is tried again when it is due. Neither costs an attempt, as long as the old nodes stop in good order, so
[give them the time for it](#when-a-process-crashes).

If someone was erased while the new version was built, its read models may show them until the erasure runner has erased
them again. It does so right after the takeover, and `store.status` shows how far it is.

### Deploying a release of Grimm that migrates

Some releases of Grimm change its own tables, such as the ones that hold the events and the checkpoints. The old nodes
may not get along with the change, so the tables stay as they are until those nodes let go of the store:

- **`Store.prepare` builds nothing.** It leaves the store as it is and reports `Signal.Startup.Postponed`. The old nodes
  go on, and may restart.
- **`open` does everything once the old nodes closed their stores.** One node migrates the tables, builds the new read
  models and takes the store over. The others wait for it.

So nobody serves for as long as the migration and the build take, and the requests that reach a new node wait for that
long.

1. **Deploy it without a changed read model.** Nothing has to be built then, and only the migration is left to wait for.
   Change the read models in the next deploy, which builds beside the running nodes again.
2. **Rehearse it on a copy of the database.** Open a store on the copy, without its runners, which would call your ports.
   `Signal.Startup.Postponed` tells you that this release migrates, and `Signal.Startup.Migrated` when it is done, so you
   learn how long that takes. Give the requests that wait more time than that, or announce the pause.
3. **Start all new nodes at once.** Each of them is healthy right away, as none of them builds yet. Then stop the old
   nodes as in any deploy.

**Until `Signal.Startup.Migrated`, you can go back.** A node that fails before it changed nothing, so stop the new nodes
and start the old ones again. What `Store.prepare` refuses in other deploys is only refused now, after the old nodes
stopped: `Defect.Retagged`, `Defect.Unversioned` and `Defect.InUse`.

**After it, no older Grimm opens the store,** but refuses to start as `Defect.UnknownSchemaVersion`. An old node that
still runs is refused its writes as after any takeover, and its reads may fail as well. If the build fails now, nobody
serves until a node with this Grimm, or a newer one, is done with it. Fix the cause and start such a node. To have the old
code back, build it with this Grimm. If you changed nothing else in the deploy, that is what you deployed.

### How long a new node waits for the old ones

`Signal.Startup.Waiting` says that a node waits, for which tenure and for how long at most. That is a minute by default
(`Store.Settings.handover`), counted from when the node opens its store. Then it takes the store over anyway, so a process
that hangs can't hold up a deploy. `Signal.Startup.TakenOver` says whether the old nodes had let go by then. If the node
migrates Grimm's own tables, it waits before that, and `Signal.Startup.Migrated` says so.

- **If `vacated` is false, an old node was still running,** and is refused its writes from now on. If that happens at every
  deploy, `handover` is shorter than it takes to start the other new nodes and stop the old ones, or something keeps the
  old ones from closing their stores.
- **An old node whose process was killed isn't waited for.** Postgres notices at once, and after half a minute if its whole
  machine is gone.
- **An old node may not be waited for although it runs,** if it lost its connection to Postgres since it opened its store,
  as after a restart of the database. It goes on serving, and is refused its writes after the takeover. A node that uses
  `store.runners` connects again within seconds, and is waited for like before.
- **A new node that is prepared connects again** if it lost its connection, once it opens its store. What it built isn't
  lost with it. But if the database is restarted between the two steps and another new node opens its store first, that one
  builds everything again, while the requests wait. If the old nodes still run then, start the new ones again as above
  before you stop the old ones.
- **A node that opens its store in one step, by `Store(…)`, waits as well.** It can't report healthy before it holds the
  store. If the old nodes are only stopped once it does, it waits for the whole limit and takes the store over while they
  serve. Open the store in two steps, or set `handover` to zero, and expect the old nodes to be refused.

### When a start fails

A start that fails changed nothing, and the old nodes go on, unless it
[migrated Grimm's own tables](#deploying-a-release-of-grimm-that-migrates) before. If it fails while it prepares the store,
fix the cause and start the new node again. It builds from nothing. If it fails while it opens the store, `open` can be
called again for as long as the prepared store is in use. What was built is kept, unless the build itself failed, so it
only folds what was appended since. That matters once the old nodes are stopped, as nobody serves until one of the new
ones does.

- **`Defect.InUse`** names what depends on a view or a table. Drop it, and create it again on the new view after the
  deploy.
- **`Defect.Unfoldable`** names the event that a read model couldn't fold. As the read model never became current, you
  can fix it without giving it another version.
- **`Defect.LockTimeout`** in the takeover mostly means that a long query of yours still read a view it had to replace.
  A takeover waits for it no longer than half of `PostgresConfig.lockTimeout`, because every append waits as well. A
  migration waits in the same way for whatever reads Grimm's own tables, such as a backup. Find such a query in
  `pg_stat_activity`, end it, and have the node call `open` again.

  Otherwise, an old node froze in the middle of a transaction, while its connection stayed open. A takeover waits for the
  transactions that run already no longer than `PostgresConfig.lockTimeout`. In `pg_stat_activity`, such a one has the
  state `idle in transaction` for long. End that node's process, and call `open` again. Postgres ends such a transaction
  by itself if you set `idle_in_transaction_session_timeout`, for example to a minute.
- **An error of the connection** after the database was restarted goes away by itself. Each connection of the store's pool
  that is gone fails one attempt, so call `open` again until it succeeds.
- **`Defect.Overtaken`** means that yet another version took the store over since this node was prepared: the node was
  forgotten in between, or two deploys that migrate Grimm's own tables ran at once. It can't be opened anymore. Start the
  version you want again.

### When a version was replaced

An old node that still has its store open at the takeover is replaced. Once it is refused its first write, it reports
`Signal.Tenure.Replaced`, once, and its runners stop for good. It never writes again, so take it out of service: no
request it gets can change anything.

```scala
for
  replaced <- Deferred[IO, Unit]
  signals = (signal: Signal) =>
    signal match
      case Signal.Tenure.Replaced(_, _) => replaced.complete(()).void
      case _                            => log(signal)
  // Ends the process once another version took the store over
  _ <- Store(model, factory, signals = signals).use(store => serve(store).race(replaced.get))
yield ()
```

- **End the process only if nothing starts it again.** Some supervisors restart whatever ends, such as systemd with
  `Restart=always`, or a Kubernetes Deployment, which restarts a container even if it exits with success.
- **Otherwise, keep it running without serving.** Have it fail its readiness check once the signal came, and leave it to
  the rollout to remove it.
- **If two versions keep replacing each other,** `Defect.Replaced` turns up on both sides, and the tenure numbers it
  names go up. Something starts old nodes again: stop those, then start the version you want once more.

A node notices with its next write. One that runs the runners notices as soon as they have something to do, which the
next event gives them. One that stands by for them asks each time it asks for the runner lock
(`Store.Settings.standby`), so it takes five seconds at most by default. One that only serves requests notices with the
next command that would append something, or that fails on what the new version wrote.

## Rolling back

**Before the takeover, stop the new nodes.** Nothing has happened to the old ones, unless the new ones
[migrated Grimm's own tables](#deploying-a-release-of-grimm-that-migrates) already. A prepared store that is released
drops what it built, and if its process is killed, the next node that builds does.

**After it, a rollback is a deploy of the old code,** and goes the same way: start a node of the old code, which builds
beside the new code's nodes, and stop those once it is healthy. Old nodes that still run stay replaced, so start new ones.
Grimm keeps no read model version for a rollback, so the old code builds its versions again from the events. A read model
that the new code didn't declare is still there, and only catches up.

A rollback can't undo what the new code wrote:

- **Event versions.** Upcasters only read old versions forward. Once the new code has appended an event at a version
  the old code doesn't know, the old code can't decode it (`Defect.Undecodable`), and a rollback past that point needs
  a release of the old code that knows the new version.
- **Tags.** The new code may change the tags of an event type that has no events. Once it has appended one, the old code
  is refused as `Defect.Retagged`, and a rollback needs a release of the old code that declares the new tags.
- **Automations.** An automation the new code added is forgotten by the old code, and starts at the head again when it
  is deployed once more: it never handles what was appended in between. An automation the new code removed starts at
  the head when the old code declares it again. Either way, the events it had set aside are forgotten for good.
- **Jobs.** A job the new code added is forgotten by the old code, but the rows it didn't get to stay open, as the events
  say so. Once it is deployed again, it goes on with them. What is forgotten is how often a row had failed.
- **Grimm's own tables.** Once a release of Grimm migrated them, an older one refuses to start
  (`Defect.UnknownSchemaVersion`), and a rollback needs a release of the old code that is built with the new Grimm.
- **Everything outside the store.** Mails sent, requests made of ports, and anything your own code did are not undone.

## When a start is refused for changed tags

> The store holds events of event types whose tags changed: Lent gained Branch. An event keeps the tags it was appended
> with, so give these event types their old tags back, and declare a new event type for other ones

Every `Lent` in the store was appended without the tag `Branch`. Nothing that looks for a branch would find them, so the
store doesn't start (ADR 0048).

1. **Keep the release before it running.** The refused start changed nothing, and didn't take the store over. If it came
   with a Grimm that migrates, it was only refused after the old nodes stopped, but before it migrated anything, so start
   them again.
2. **Give `Lent` its old tags back:** add what the message says it lost, remove what it gained, and derive the others
   from the fields it names after `instead of`.
3. **Declare a new event type for the new tags,** such as `LentAtBranch`, and have commands emit it from now on. What
   handled `Lent` handles both.
4. **If a constraint or a decision needs the tag on what happened before,** append an event of the new type for each
   `Lent` it concerns, with a command of your own. A constraint over branches, for example, only knows the claims of
   events that carry one.

There is no way to add the tag to events that are stored already.

An event type can change its tags freely until the first event of it is appended. The order they are declared in never
matters. A field that a tag is derived from can be renamed or nested in a new version, as long as every event stored
keeps the tag it has. To make sure of that, the first start with it reads every event of that type.

## Automations and jobs

Both do work in the background: they react to what was recorded, call a port if they have one, and issue a command. They
run on one node at a time, the one that [runs the runners](#which-process-runs-the-runners). The sample has
[automations](../modules/sample/src/main/scala/io/taig/grimm/sample/abstracts.scala) and
[a job](../modules/sample/src/main/scala/io/taig/grimm/sample/recordings.scala).

### Which one to use

**Use an automation for what follows from an event at once,** such as the mail that confirms a registration. **Use a job
for what has a priority or a due date, or what somebody wants to see waiting,** such as a recording that is transcribed
after a week, the urgent ones first (ADR 0068).

| | Automation | Job |
| --- | --- | --- |
| Takes | the events that trigger it, in the order they were recorded | the rows of a read model that are due, the most urgent first |
| Starts, if it is new | with the next event | with everything that is open |
| Tries again | for good, or for as long as it declares | as often as it declares |
| Once it gives up | only a signal says so | its last command records it |
| If one fails | goes on with the next event | goes on with the next row |

An automation that has a thousand requests before the one somebody is waiting for works off the thousand first. A job
takes whatever is most urgent by then. But it needs a read model that holds what is open, and events that take a row off
it.

### What both have to bear

Both are at least once (ADR 0004). If a process ends after the port answered and before the command's events are in the
store, nobody knows of the answer, and the next attempt calls the port again.

- **The port may get the same request again.** Put into it what the receiver can recognize it by, such as the id of a
  registration or the key of the row. Most providers that charge for a request take such a key. If one doesn't, a mail
  may go out twice.
- **The command decides by what is so by then.** Have it read whether its work is still wanted, and refuse if it isn't
  or if it is done already. List that rejection in `.drops(…)`. An attempt that is made again mints the same `fresh`
  ids, unless an event changed its row.
- **A job's command has to change its row.** Nothing but an event takes it off the list, so an attempt that leaves the
  row as it was counts as failed.
- **The order isn't kept once something failed.** A later event may be handled before an earlier one, even with a
  `concurrency` of one. If the receiver depends on the order, send something with each request that it can compare, such
  as a version.

### What a new one starts with

**A new automation starts with what comes next.** It is registered at the head as the store is taken over, and never
looks back. If it should have done something about what was there before, execute the command for it yourself, or
declare a job.

**A new job starts with everything that is open,** however long ago it was asked for (ADR 0071). So with the first node
that runs it, it may call its port for thousands of rows that were there before anybody thought of the job. The same
goes for one that was switched off for a month, and for the rows that an [imported history](#importing-a-history) leaves
open.

- **Look at what is open first.** `store.backlog` with the job's lookup says how many rows are due and since when, and
  how many are due later. If the read model is new as well, deploy the job switched off. The status shows its backlog
  all the same.
- **Close what nobody needs anymore,** with a command that takes the row off the list, such as the one that the job
  issues once it gives a row up. Nothing else does: a row doesn't get too old by itself.
- **Start it slowly** if its provider can't take that many requests at once. Its `concurrency` in `Store.Settings.jobs`
  is one by default.

What is asked for meanwhile doesn't wait for the old rows to be done, if it is more urgent: the job looks at the whole
list again after each row.

### What the status shows

`store.status` says of each automation and each job what it does and what it isn't done with (ADR 0074). Every node
answers alike, whether it runs the runners or not.

- **`state` says why nothing happens,** if so:
  - `Paused`: its provider [is to be left alone](#when-a-provider-is-out-of-reach-or-wants-to-be-left-alone), `until` a
    time, and has been `since` another one.
  - `BackingOff`: [the store fails it](#when-a-runner-backs-off), and has `since` a time.
  - `Disabled`: the settings of the node you asked switch it off.
  - It is `Running` also if no node holds the `runnerLock`, so look at that as well.
- **`progress.oldestPending` says how long the oldest event has waited** that an automation hasn't tried yet. What it
  set aside isn't among them.
- **`backlog.due` says how many rows a job would take right now,** and since when the `first` of them is due.
  **`backlog.later`** says the same of those that are due later. Neither counts what the job works on, nor a row that
  failed and waits for its next attempt.
- **`attempts.running` lists what it works on,** which is as much as its `concurrency` at most. If that stays the same,
  a call of its port hangs.
- **`attempts.setAside` lists what failed and is tried again:** the 20 that failed most, each with how often it failed
  and `since` when, the class of the last error and when it is tried next, and how many `others` there are.
- **`attempts.crashed` lists what a node was working on that is gone.** See
  [When a process crashes](#when-a-process-crashes).
- **`givingUp` lists the rows that used up their attempts,** in the same way. A row is there only until the job's last
  command was accepted, which takes a moment. One that is set aside there needs you.

**`since` tells a minute from a day** (ADR 0075). Of an event or a row, it is when the first attempt that failed began.
Of a runner that backs off, it is when the store first failed it, without the runner getting anything done after that.
Of one that is `Paused`, it is when its port first asked to be left alone, without an answer after that. It is a time on
the wall, which no further failure changes, and neither does a restart, a deploy or a pause. What fails or pauses after
a success starts over, and so does a row once an event changed it.

**An automation or a job keeps up** as long as what it has to do doesn't grow, and the oldest of it waits no longer than
you expect. If one doesn't, give it a higher `concurrency` in `Store.Settings.automations` or `Store.Settings.jobs`, as
long as its provider can take that many requests at once.

**A row is listed by its key,** which is personal if you made it so, such as an email address. Then show the status only
to those who may see that, and don't write a `Signal.Job` to your log, as it holds the key as well. Nothing else of an
event or a row is in either.

The status counts all rows that are on the list of each job. With hundreds of thousands of them, this takes a few
hundred milliseconds. So have a dashboard ask for it every few seconds, and not for each of its viewers.

### When something keeps failing

**Neither stops at what fails.** An automation sets the event aside, and a job the row, goes on with the next one, and
tries it again after a pause that doubles with each failure, from a second up to an hour by default (ADR 0065). A single
failure is normal, and needs nobody.

- **An automation never gives up,** unless it declares a time for that, so what fails for good stays in the status until
  somebody solves it.
- **A job gives a row up** once it failed as often as the job declares. It issues its last command then, without calling
  the port again (ADR 0072).

| What happened | Of an event | Of a row |
| --- | --- | --- |
| An attempt failed | `Signal.Automation.SetAside` | `Signal.Job.Failed` |
| It succeeded after that | `Signal.Automation.Recovered` | `Signal.Job.Recovered` |
| Its process died, which comes right before the failure | `Signal.Automation.Crashed` | `Signal.Job.Crashed` |
| It was given up | `Signal.Automation.GivenUp` | `Signal.Job.GivenUp` |
| The last command failed | | `Signal.Job.GivingUpFailed` |

What to do depends on the class of the error. Its message is nowhere, as it could quote personal data. If the class
doesn't tell you enough, log the error in the port's handler, where you know what may be logged.

1. **Many fail with the same error of their port:** the provider is down, or refuses your credentials. Have the handler
   [say so](#when-a-provider-is-out-of-reach-or-wants-to-be-left-alone), or a job uses up the attempts of everything
   that is due. Once the cause is gone, each of them succeeds at its next attempt. If they would be given up before
   that, switch the automation or the job off until then, which loses nothing. An event whose time is over by then has
   another attempt.
2. **One fails again and again with an error of its port:** the provider doesn't accept this one request. If it never
   will, have the handler answer with a response that says so instead of raising an error, and record it with the
   command.
3. **`Defect.Undropped`:** its command is rejected. If nothing is left to do in that case, add the rejection to
   `.drops(…)`. Otherwise, do what the command misses. The next attempt decides anew by what is so by then.
4. **`Defect.Unmoved`** is a mistake in a job: it skipped the row, or its command was accepted or dropped, and the row
   is as it was. Have the command emit an event that the read model folds into the row, or have the lookup not find such
   rows. In a test, `store.settle` answers with the error, whose message says how the attempt ended.
5. **`io.taig.grimm.store.Crashed`:** the process died. If that happens to the same one again, it is most likely the
   cause. See [When a process crashes](#when-a-process-crashes).
6. **Any other exception:** something you declared threw. Fix it and deploy. What is set aside stays so, and is tried
   again when it is due.

**You can also end it without a deploy.** An automation that skips an event by what is so by then is done with it, so
execute a command that makes it pointless. Any event in a row makes it another piece of work, which is tried at once and
hasn't failed yet. So if a row fails because of what it says, correct that.

**`Signal.Automation.GivenUp` is the last you hear of an event.** Log it, as neither the status nor an event tells of
it. If what the event should have led to still matters, do that yourself. What the domain should know of a failure
belongs in the port's response, or in the last command of a job.

**`Signal.Job.GivingUpFailed` needs you.** The job can neither do its work for the row nor give it up, and only tries
the last command again, every hour by default. Most of the time, the command has to change, so deploy a version in which
it is accepted.

Two things decide for how long something is tried:

- **The declaration says when to give up,** because that decides what gets lost: `.givesUp(after = 1.day)` for an
  automation, and `.givesUp(attempts = 3)(…)` for a job. The time counts from the first attempt, and not from when the
  event was recorded. It goes on while nothing runs. Another time or number also applies to what failed already, from
  the moment a node with it runs the runners.
- **The settings say how long the pauses are,** `pauses` in `Store.Settings.automations` and `Store.Settings.jobs`. With
  the defaults, three attempts at a row are over within three seconds, and ten within nine minutes. With a shorter
  `limit`, things succeed sooner after an outage, and a provider that is down gets more requests.

While an automation or a job is switched off, it tries nothing and gives nothing up, and keeps what it knows. While it
is on, what failed doesn't hold up what is new: an automation takes turns between the two, and a job takes a row again
by its urgency once the pause is over.

### When a provider is out of reach or wants to be left alone

A provider that is down, or whose limit is reached, refuses every request for a while. That is no failure of the event
or the row, so have the port's handler say "not now". The whole automation or job pauses then, and nothing counts a
failure for it (ADR 0069):

```scala
val mail: Mailer.Handler[IO] = request =>
  client.send(request).flatMap:
    case Sent(id)                 => IO.pure(MailResponse.Accepted(id))
    case Refused(reason)          => IO.pure(MailResponse.Refused(reason))
    case LimitReached(Some(wait)) => IO.realTimeInstant.flatMap(now => IO.raiseError(Port.NotNow(Some(now.plus(wait)))))
    case LimitReached(None)       => IO.raiseError(Port.NotNow())
    case OutOfReach               => IO.raiseError(Port.NotNow())
```

**Without this, an outage uses up the attempts of everything that is due.** A job that declares three attempts is done
with a row after three seconds. It goes on with the next one while the provider is still down, and so on until it gave
all of them up. Every automation that declares when it gives up loses events in the same way, only later.

- **Only say it if the next request would fail as well:** the connection is refused, the provider says that it is
  unavailable or that you sent too much, or it doesn't accept your credentials. If one request runs into a timeout or an
  error of the provider, that may be due to the request. Raise it as it is, and only that one waits. As "not now" costs
  no attempt, a request that always leads to it would hold up everything else for good.
- **With a time,** it starts nothing before that, neither something new nor what is set aside.
- **Without one,** it pauses for a minute, then two, four and so on up to half an hour, as long as the provider refuses.
  The first answer starts that over. So after a long outage, it may take half an hour until it goes on. If that is too
  long, name a time yourself.
- **The time for which an automation tries an event** stands still during the pause.
- **A job gives nothing up during a pause** either, although its last command calls no port.

`store.status` shows `Paused` with the time it goes on at, and an event that was refused as pending. Its `since` says
when the first pause began, if the provider hasn't answered after it, however many there were. If that was yesterday,
look at the provider, and don't wait for the next pause to end. `Signal.Runner.Paused` reports when a pause begins or
gets longer, and `Signal.Runner.Unpaused` when the provider answered again. Nothing is reported as the time is over.

- **A restart doesn't end a pause,** and neither does a deploy. If you know that the provider is back, wait for the end
  that the status shows.
- **If it runs into the limit all the time,** lower its `concurrency`.

### When a process crashes

An event or a row may be what brings the process down, such as one whose request needs more memory than there is. So
whatever a node was working on as it crashed has failed once (ADR 0070). The next node that runs the runners reports the
crash, and tries it again after its pause, or gives it up if that was the last attempt. The status shows
`io.taig.grimm.store.Crashed` as the class of its last error.

Until a node comes across it, the status lists it as `crashed`, with the id of the node that worked on it. It stays
there for as long as no node runs the runners, or the automation or the job pauses, is switched off or has more urgent
rows to take.

- **One crash says little.** It hits everything that was being worked on, and most of that succeeds on its next attempt.
  If the same one crashes again, it is most likely the cause. Switch its automation or job off, or give it a
  `concurrency` of one to find out which it is, and then fix what handles it.
- **Stop a process in good order,** or each deploy looks like a crash. On the signal to stop, which is `SIGTERM` on most
  platforms, have the application release its store. That cancels what runs, without waiting for the ports, and takes it
  back, so it costs no attempt and the next node goes on with it at once. It takes a moment if the store answers, and six
  seconds at most if it doesn't: three to stop the runners, and three to close the store. If the platform kills the
  process before that, give it a longer grace period.
- **A process that can't reach the store as it stops** can't take anything back, so what it was working on failed as
  well. Something in it may still wait for an answer then, for up to a quarter of an hour. That holds up nothing, but a
  `ZIOApp` waits for everything in it before the process ends. Set its `gracefulShutdownTimeout` to less than the grace
  period of your platform.
- **A new version that doesn't wait for the old nodes** takes the store from them while they still work (see
  [How long a new node waits for the old ones](#how-long-a-new-node-waits-for-the-old-ones)). What they work on fails
  once as well.

### When a runner backs off

`Signal.Runner.BackingOff` names the runner and the class of the error. It is tried again after a second, and after
twice as long each time, up to a minute by default (`Store.Settings.backoff`). `Signal.Runner.Resumed` says that it is
over. Until then, the status shows `since` when. If an automation or a job backs off again before it was done with any
event or row, that is still the time of the first failure, whichever node ran it.

- **An automation or a job backs off only if the store fails it,** such as a connection that is lost or a lock that
  isn't free in time. The status shows `BackingOff`. Nothing is set aside for it, and no attempt is counted. It goes on
  where it was once the database answers.
- **An async read model or the erasure runner also backs off at an event that it fails at.** It tries that one for good
  and nothing after it, as a row that left out an event would be wrong, and a key that wasn't destroyed has to be. The
  status shows `BackingOffAt`, with the position of the event, or of the checkpoint if the store is to blame. Until it
  succeeds, the rows stay as they were, and `store.await` ends in a `Timeout`. Most of the time, a projection threw: fix
  it and deploy, and the read model goes on from there. Give it a new version if the fix also changes what it made of
  earlier events.

## Which process runs the runners

The runners keep the async read models up to date, run the automations and the jobs, and erase. They run where
`store.runners` is in use, on one node at a time, which holds the runner lock (ADR 0066). Every other node that uses
them stands by, and takes over within seconds once that one is gone. `store.status` names the holder as `runnerLock`, by
the id of its node.

**A process that only answers requests can leave them to another one.** Don't use `store.runners` in it. Then it never
asks for the lock, and needs no handlers for the ports. What it appends wakes the runners of the other process at once
(ADR 0067). Both have to be of the same application version, so deploy them together.

**At least one process has to run them.** As long as `runnerLock` names nobody, no async read model is caught up, no
automation and no job works, and nobody is erased. Nothing is lost by it: the runners go on from where they were once a
process with `store.runners` is up.

### What keeps a process from resting

Runners that have nothing to do ask the database for nothing, so that both it and the process can rest. This is what
wakes them, or keeps the one or the other busy:

- **An append,** by any process. Every node is told of each one, also one that only answers requests, but only the one
  that runs the runners looks at the store for it.
- **What falls due:** a row of a job, an event or a row that failed, which is tried again every hour by default for as
  long as it isn't solved, and the end of a pause.
- **An hour in which nothing woke a runner,** after which it looks once.
- **Standing by.** A node that uses `store.runners` without holding the lock asks for it every five seconds
  (`Store.Settings.standby`). So use them in as few processes as it takes, or ask less often.
- **Waiting,** in `store.await` and `store.awaitErasure`, which look four times a second (`Store.Settings.poll`) and end
  after seconds.
- **Whoever asks for the status,** such as a dashboard, or a probe that reads from the store.
- **The connections to the database.** If nothing else is sent, either end of each asks every quarter of a minute
  whether the other one is still there. That is no statement, and nothing runs for it, but a platform that puts a
  process to sleep once it sends nothing may take it for awake. If a database cuts its connections as it is suspended,
  the node that runs the runners connects again, which wakes the database.

## Sizing the database's connection limit

Every node opens two pools of its own (ADR 0005), set in `PostgresConfig`:

- the store's pool, of `poolSize` connections (10 by default), which serves commands, reads, lookups, waits and the
  runners
- the key store's pool, of `keyPoolSize` connections (2 by default), kept apart so an append, or the last attempt
  of a command, that holds the store-wide lock can always fetch its keys, even while every connection of the store's
  pool waits for that lock

Besides them, it holds one connection from when it prepares its store until it closes it. The locks that say who builds,
who has the store open (ADR 0058) and who runs the runners (ADR 0066) belong to that connection's session, and with
`LISTEN`, Postgres tells it of every append, which wakes the runners (ADR 0067). So connect Grimm to Postgres directly, or
through a pooler that keeps a session on one connection, such as PgBouncer in session mode, and not in transaction mode.
`pg_stat_activity` shows that connection as `grimm` and the id of the node, which is the one that `store.status` names as
the holder of the runner lock. If you end it there, another node takes the runners over.

A Java runtime that you put together with `jlink` needs the module `jdk.net`, with which a node has its system watch its
connections.

If the database vanishes without a word, as when its machine does, both ends of every connection notice that within half a
minute. But what a node had just sent then may keep its connection of the pool for up to a quarter of an hour, also once
the database is back under another address. If a node has too few connections left after such an outage, start it again.

Your application connects to the same database with pools of its own, for its tables and any SQL over the read models'
views. Grimm shares no connection with them. So the database's `max_connections` has to hold, at once:

```
nodes × (poolSize + keyPoolSize + 1)
+ every pool of your application, on every node
+ whatever else connects: migrations, consoles, monitoring, backups
+ superuser_reserved_connections (3 by default)
```

For example, three nodes with the defaults, each with an application pool of 10, need 3 × (10 + 2 + 1) + 3 × 10 + 3 = 72
connections before anything else connects. Postgres allows 100 by default.

Count the nodes as they run during a deploy. Old and new nodes overlap for as long as the new version is built and until
the old ones are stopped, and each of them has its pools and its connection. In the example, a deploy that starts all
three new nodes before it stops an old one needs 3 × 13 + 3 × 10 = 69 more, which is more than Postgres allows by
default.

## Commands that change the same thing at once

A command that lost a race, because another one changed what it had read, reads and decides again, three times by
default (`Store.Settings.retries`). Its last attempt holds the store-wide lock while it reads, so it can't lose again,
and every other append waits until it is done (ADR 0049). Commands that don't meet never get that far.

- **Watch `Signal.Command.Retried`.** Its `attempt` equals `retries` when the next attempt holds the lock. If that
  happens often for one command, many callers compete for the same thing. How long each of them holds up the store
  depends on how many events the command reads.
- **`Defect.LockTimeout` means the lock wasn't free in time,** within five seconds by default
  (`PostgresConfig.lockTimeout`). The command changed nothing and isn't tried again. Something holds the lock for long,
  or more commands wait for it than the store gets through. Each of them keeps a connection of the store's pool while it
  waits, so other reads may wait as well.
- **With `retries` at 0, every command holds the lock from its first read.** No command decides twice, but all of them
  wait for each other. More retries keep commands off the lock for longer, at the price of deciding in vain more often.

## Finding out why a statement failed

A statement that fails on Postgres raises a `StatementFailure`. It names Postgres's error code, the constraint, column
and table concerned, and the statement, but no value (ADR 0036), so it can go to a log or an error tracker as it is.
Postgres's message and its `DETAIL` may quote events, rows and keys, so the store drops them.

They are in Postgres's own log, which by default holds the message, `DETAIL`, `CONTEXT` and the statement of every error.
Treat that log as you treat the data. To keep values out of it as far as Postgres can:

- Set `log_error_verbosity = terse`, which leaves out `DETAIL`, `HINT`, `QUERY` and `CONTEXT`. The message itself stays,
  and can quote a value.
- Leave `log_parameter_max_length_on_error` at `0`, its default. Any other value adds the arguments of a failed
  statement.
- Leave `log_statement` and `log_min_duration_statement` off, their defaults, or set `log_parameter_max_length = 0`
  beside them. Otherwise they log the arguments of statements that succeed.

## Lookups

What the filters and orderings of a lookup cost on Postgres, and how to declare one that stays fast.

### Leaving out the filters of a lookup

A caller may leave out a filter that is declared `.optional` (ADR 0050). Postgres then plans the statement without it,
but the lookup's indexes stay the ones it has. A GIN for its `Contains` and `StartsWith` filters or a GiST for `Near`
and `Overlaps` still narrows the rows down. The B-tree is the one that can have the rows in the lookup's order, and it
is over the columns of the `Equal` filters, in the order they are declared, then those of the `Range` filters, then the
orderings and the key. A lookup that is `counted` has no order, so its B-tree ends with the filters.

```scala
val byRoom = lookup(session =>
  (
    Equal(session.conference, ConferenceId.schema),
    Equal(session.room, RoomId.schema).optional,
    Ascending(session.start, instant)
  )
).paged
```

With both arguments, the B-tree `(conference, room, start, …)` holds the sessions that match in order, so Postgres can stop
once the page is full. Without the room, it still finds the sessions of the conference, but has them room by room, so
Postgres reads all of them and sorts them, for each page again. That is fine for the sessions of one conference, and slow
for a million rows.

- **Declare the `Equal` filters that are always given first,** and those that can be left out after them, so that the
  B-tree still narrows the rows down.
- **If a large list is mostly read without a filter, declare a second lookup without it.** Its B-tree has the order. A new
  lookup needs a new version of the read model.
- **Making a filter optional needs no new version,** nor does making it required again.

### Leaving rows out of a lookup

`ContainsNone` leaves out the rows whose collection holds one of the given elements (ADR 0061). No index serves it, as it
asks for all the rows that an index wouldn't find. Postgres tests it on each row that something else finds:

```scala
val nearOthers = lookup(stop => (Near(stop.place), ContainsNone(stop.lines, string))).paged
val byName = lookup(stop => (ContainsNone(stop.lines, string), Ascending(stop.name, string))).paged
val notServedBy = lookup(stop => ContainsNone(stop.lines, string)).list
```

- **Beside another filter, it costs a test for each row that one finds.** `nearOthers` narrows the rows down through the
  GiST, and tests those within the circle.
- **Beside an ordering, it costs a test for each row up to the end of the page.** `byName` walks the B-tree in order and
  skips what is left out. That is fast while few rows are, and reads all of them if hardly any is left.
- **On its own, it reads every row of the read model.** `notServedBy` has no index at all. As a `list`, it answers with
  most of the rows anyway. As a `paged` lookup, it reads and sorts all of them for each page, and so does counting them,
  so give a large read model a filter or an ordering beside it.

### Finding what is due

A lookup declared with `due` finds the rows that wait to be worked on, the most urgent first (ADR 0073):

```scala
val byUrgency = lookup(open => Descending(open.priority, int)).due(open => open.due)
```

Its B-tree is over the columns of the other filters, then the orderings, the instant and the key, here
`(priority, due, …)`. Postgres reads a page from it in order, and skips from one priority to the next past the rows that
are due later. So a page costs about the same however many rows wait.

- **Order by values of which there are few,** such as a priority of 1 to 5. Every distinct value is a place in the B-tree
  that Postgres has to look at, as some of its rows may be due. With a value that is nearly unique, it reads the whole
  index for a page while hardly any row is due.
- **Don't ask for the backlog more often than someone looks at it.** `store.backlog` goes through every row that the
  filters match, whether it is due or not. A job does so each time it has nothing left to take, to find out how long it
  can rest.
- **What is said of filters that are left out holds here as well.** Without an `Equal` filter that its B-tree begins with,
  Postgres sorts all that is due for each page.
