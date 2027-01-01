# Operating a store

How to import a history into a Grimm store on Postgres, and how to deploy, roll back, size and watch one. Grimm v0 lets one
application version write to a store at a time (ADR 0056), and most of what follows comes from that. A new one builds what
it needs beside the running one (ADR 0057), waits until that one let go of the store, and then takes it over (ADR 0058).
If it brings a release of Grimm that changes Grimm's own tables, it only builds after that wait (ADR 0059).

## Importing a history

An application that moves onto Grimm brings its old data over as events, before it opens the store for the first time
(ADR 0044). Each event brings the time it really happened and its own metadata, and nothing reacts to any of them: no
command is executed, no constraint is checked, and no automation runs.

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

- **`Store.prepare` builds** the new read models while the old nodes go on, however long that takes.
- **`open` waits until every old node closed its store,** and then takes the store over in one transaction. From then on
  every write of an old node is refused as `Defect.Replaced`.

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
is deployed by the same steps, but nothing is built before the old nodes stopped, so read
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
   - It registers every new job, which [starts with what is open](#when-a-job-is-new), and forgets every job the new code
     no longer declares, with what it knows of the rows that failed.
   - It ends the old version's hold on the store.

Automations and jobs are at least once (ADR 0004). An event that an automation was handling when its node stopped is
handled again right after the deploy, and so is a row that a job was working on, so either may call its port again. What
was set aside before stays so, and is tried again when it is due. Neither costs an attempt, as long as the old nodes
stop in good order, so [give them the time for it](#when-a-process-crashes).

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

## When an event keeps failing

An automation doesn't stop at an event that fails. It sets the event aside, goes on with the next one, and tries it again
after a pause that doubles with each failure, from a second up to an hour by default (ADR 0065). It never gives up, unless
it declares a time for that, so what fails for good stays where you find it.

- **`store.status` lists what is set aside** for each automation: the event's position, how often it failed, the class of
  the last error and when it is tried next. It lists the 20 that failed most, and says how many `others` there are
  (ADR 0074).
- **`Signal.Automation.SetAside` reports each failure** as it happens, and `Signal.Automation.Recovered` the event that
  succeeded after one. A single failure is normal. Raise an alert for an event with many `failures`, or for many events
  set aside at once.
- **`Signal.Automation.Crashed` reports an event whose process died** while it was handled, right before the signal that
  says what comes of it. See [When a process crashes](#when-a-process-crashes).
- **`Signal.Automation.GivenUp` reports an event that an automation gave up.** Log it, as the status doesn't list the
  event anymore and nothing else tells of it. Nothing tries it again either. If what it should have led to still matters,
  do that yourself, such as with a command.

None of them holds the error's message, which could quote personal data. If the class doesn't tell you enough, log the
error in the port's handler, where you know what may be logged.

1. **Many events of one automation fail with the same error:** what its port calls is down, or refuses your credentials.
   There is nothing to do in the store. Once the cause is gone, each event succeeds at its next try. New ones are handled
   right away, as they take turns with those set aside. If the automation gives up before that is likely, switch it off
   or deploy a longer time, as either loses nothing.
2. **One event fails again and again with an error of its port:** the provider doesn't accept this one request. If it
   never will, have the handler answer with a response that says so instead of raising an error, and the automation record
   it or do nothing.
3. **It fails with `Defect.Undropped`:** its command is rejected. If the event needs nothing done in that case, add the
   rejection to the automation's `.drops(…)`. Otherwise, do what the command misses. The next try decides anew by what
   is so by then.
4. **It fails with `io.taig.grimm.store.Crashed`:** the process died while it handled the event. If that happens to the
   same event again, it is most likely the cause. See [When a process crashes](#when-a-process-crashes).
5. **It fails with any other exception:** something you declared threw. Fix it and deploy. The event is tried again when
   it is due, as it was before the deploy.

An event that became pointless needs no help: if the automation skips it by what is so by then, it is no longer set
aside. So you can also get rid of one by executing a command that makes it pointless.

- **How long the pauses are** is set per automation, in `Store.Settings.automations`. Its `pauses` begin at `initial`
  and grow up to `limit`. With a shorter limit, events succeed sooner after an outage, and a provider that is down gets
  more requests.
- **For how long an event is tried** is declared with the automation, `.givesUp(after = 1.day)`, because it decides what
  gets lost. The time counts from the first try and goes on while nothing runs, but an event whose time is over by then
  has another try before it is given up. It stands still while the automation pauses, as its provider asked for. Nodes
  that declare different times share the store, and the one that runs the runners goes by its own. So a longer or a
  shorter time also applies to what is set aside already.
- **While an automation is switched off,** nothing it set aside is tried or given up. Once it is on again, whatever is
  due is tried.
- **The order isn't kept.** A later event may be handled before one that failed, even with a `concurrency` of one. If the
  receiver depends on the order, send something with each request that it can compare, such as a version.
- **If the store itself fails,** nothing is set aside. The automation backs off like any other runner, which the status
  shows as `BackingOff`, and goes on where it was.

An async read model and the erasure runner still stop at an event they fail at, and try it again for good, as they can't
leave one out. The status shows them as `BackingOffAt`, which names the position and the error's class.

## When a process crashes

An event may be what brings the process down, such as one whose request needs more memory than there is. So whatever a
node was handling as it crashed has failed once (ADR 0070). The next node that runs the runners reports
`Signal.Automation.Crashed`, sets the event aside, and tries it again after its pause. The status shows
`io.taig.grimm.store.Crashed` as the class of its last error.

Until a node comes across it, the status lists the event as `crashed`, with the id of the node that handled it. It stays
there for as long as no node runs the runners, or the automation pauses or is switched off.

- **One crash says little.** It hits everything that was being handled, and most of that succeeds on its next try. Raise an
  alert if the same position crashes again: that event is most likely the cause. Switch its automation off, or give it a
  `concurrency` of one to find out which event it is, and then fix what handles it.
- **Stop a process in good order,** or each deploy looks like a crash. On the signal to stop, which is `SIGTERM` on most
  platforms, have the application release its store. That cancels what the automations handle, without waiting for their
  ports, and takes it back, so it costs no attempt and the next node handles it at once. Grimm needs three seconds at most
  for it, and a moment if the store answers. If the platform kills the process before that, give it a longer grace period.
- **A process that can't reach the store as it stops** can't take anything back, so what it was handling failed as well.
- **A new version that doesn't wait for the old nodes** takes the store from them while they still handle events (see
  [How long a new node waits for the old ones](#how-long-a-new-node-waits-for-the-old-ones)). Those events fail once as
  well.

## When a job is new

**A job starts with everything that is open,** however long ago it was asked for (ADR 0071). An automation starts at the
head and never looks back, but a job takes whatever its lookup finds. So with the first node that runs it, a new job may
call its port for thousands of rows that were there before anybody thought of the job, and the same goes for one that
was switched off for a month.

- **Look at what is open before you deploy it.** `store.backlog` with the job's lookup says how many rows are due and
  since when, and how many are due later. If the read model is new as well, prepare it and ask then.
- **Close what nobody needs anymore,** with a command that takes the row off the list, such as the one that the job issues
  once it gives a row up. Nothing else does: a row doesn't get too old by itself.
- **Start it slowly** if its provider can't take that many requests at once. Its `concurrency` in `Store.Settings.jobs`
  is one by default. Or deploy it switched off, and switch it on later.

It works from the most urgent row that is due down to the least urgent one, and looks at the whole list again after each.
So what is asked for meanwhile doesn't wait for the old rows to be done, if it is more urgent.

## Whether a job keeps up

`store.status` shows for each job what it has to do and what it began with (ADR 0074). Every node answers alike, whether it
runs the runners or not.

- **`backlog.due` says how many rows the job would take right now,** and since when the `first` of them is due. If both grow
  for longer than you expect, the job doesn't keep up. Raise an alert for how long the first one has waited, as a number
  that is fine for one job is too much for another.
- **`backlog.later` says how many rows are due later,** and when the `first` of them is.
- **`attempts.running` lists the rows that it works on,** which are as many as its `concurrency` at most. If they stay the
  same, a call of its port hangs.
- **`attempts.setAside` lists the rows that failed** and are tried again, the 20 that failed most, and how many `others`
  there are. They aren't due before their pause is over, so they don't make the backlog longer until then.
- **`givingUp` lists the rows that used up their attempts** in the same way. A row is there only for a moment, until its
  last command was accepted. One that is set aside there with more failures than the job declares attempts needs you, as
  that command fails. See [When a row of a job keeps failing](#when-a-row-of-a-job-keeps-failing).
- **`attempts.crashed` lists the rows whose node is gone,** which the job hasn't come across yet. See
  [When a process crashes](#when-a-process-crashes).
- **`state` says why it takes nothing,** if it doesn't: it is `Paused`, `Disabled` or `BackingOff`, as the store fails it.
  It is `Running` also if no node holds the `runnerLock`, so look at that as well.

If a job doesn't keep up, give it a higher `concurrency` in `Store.Settings.jobs`, as long as its provider can take that
many requests at once.

**A row is listed by its key,** which is personal if you made it so, such as an email address. Then show the status only to
those who may see that. It never holds anything else of the row.

The status counts all rows that are on the list of each job. With hundreds of thousands of them, this takes a few hundred
milliseconds. So have a dashboard ask for it every few seconds and not for each of its viewers.

## When a row of a job keeps failing

A job doesn't stop at a row that fails either. The row waits for a pause that doubles with each failure, from a second up
to an hour by default, and the job goes on with the next one. Once the pause is over, the row is taken by its urgency. Once
the row failed as often as the job declares, the job gives it up with its last command, without calling the port again
(ADR 0072). What makes a row fail, and what helps, is the same as [for an event](#when-an-event-keeps-failing), other than
what follows here. The status [lists the rows that failed](#whether-a-job-keeps-up), and apart from those the ones that the
job gives up.

- **`Signal.Job.Failed` reports each failure** as it happens, and `Signal.Job.Recovered` the row that succeeded after one.
  `Signal.Job.Crashed` comes before the failure of a row whose process died.
- **`Signal.Job.GivenUp` reports a row that the job gave up,** once its last command was accepted. What that command
  appended is in the store, so if that matters to somebody, show it to them.
- **`Signal.Job.GivingUpFailed` needs you.** Raise an alert for it. The job can neither do its work for the row nor give it
  up, and only tries the last command again, every hour by default. The class of the error says why. Most of the time, the
  command has to change, so deploy a version in which it is accepted. An event that changes the row helps as well.
- **`Defect.Unmoved` is a mistake in the job:** it skipped the row, or its command was accepted or dropped, and the row
  is as it was. Nothing but an event takes a row off the list. Its message says how the attempt ended. Have the command
  emit an event that the read model folds into the row, or have the lookup not find such rows.
- **These signals hold the row's key.** If the keys of a read model are personal, such as an email address, don't write
  them to your log.
- **How often a row is tried** is declared with the job, `.givesUp(attempts = 3)(…)`, because it decides what gets lost.
  With the default pauses, three attempts are over within three seconds and ten within nine minutes. For a provider that
  may be down for a day, declare more, or make the pauses longer. A number that was deployed just now also applies to the
  rows that failed already.
- **An event in the row starts it over.** Whatever changes the row makes it another piece of work, which is tried at once
  and hasn't failed yet. So if a row fails because of what it says, correct that, and there is no need to wait.
- **How long the pauses are** is set per job, in `Store.Settings.jobs`, as for an automation.
- **While a job is switched off,** it takes no row, gives none up, and keeps how often each one failed.
- **A crash counts for a row** as it does [for an event](#when-a-process-crashes). Stopping a process in good order spares
  the rows it works on an attempt as well.
- **If its provider asks to be left alone,** the whole job pauses, as
  [an automation does](#when-a-provider-asks-to-be-left-alone). It gives no row up until it goes on.

## When a provider asks to be left alone

A provider that reached a limit refuses every request for a while. That isn't an event's failure, so have the port's
handler say so, and the whole automation pauses (ADR 0069):

```scala
val mail: Mailer.Handler[IO] = request =>
  client.send(request).flatMap:
    case Sent(id)                 => IO.pure(MailResponse.Accepted(id))
    case LimitReached(Some(wait)) => IO.realTimeInstant.flatMap(now => IO.raiseError(Port.NotNow(Some(now.plus(wait)))))
    case LimitReached(None)       => IO.raiseError(Port.NotNow())
```

- **With a time,** the automation starts nothing before it, neither a new event nor one that is set aside.
- **Without one,** it pauses for a minute, then two, four and so on up to half an hour, as long as the provider refuses.
  The first answer starts that over.
- **No event counts a failure for it,** and none is given up because of it. What was refused is handled after the pause.

`store.status` shows `Paused` with the time the automation goes on at. What it was refused shows as pending meanwhile, in
`progress.oldestPending`. `Signal.Runner.Paused` reports when a pause begins or gets longer, and `Signal.Runner.Unpaused`
when the provider answered again. Raise an alert if an automation pauses again and again without an `Unpaused` in between:
its provider may have blocked you.

- **A restart doesn't end a pause,** and neither does a deploy. If you know that the provider is back, wait for the end
  that the status shows. It is half an hour at most, unless the provider named a later one.
- **If an automation runs into the limit all the time,** lower its `concurrency` in `Store.Settings.automations`.
- **Only raise it for the provider as a whole.** If it refuses a single request, raise another error, and only that event
  waits.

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

A Java runtime that you put together with `jlink` needs the module `jdk.net`, with which a node has its system watch that
connection.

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

## Leaving out the filters of a lookup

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

## Leaving rows out of a lookup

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

## Finding what is due

A lookup declared with `due` finds the rows that wait to be worked on, the most urgent first (ADR 0075):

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
