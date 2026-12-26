# A migration of Grimm's own tables waits for the version before to let go

Implements #148. Amends ADR 0056, ADR 0057 and ADR 0058, under which Grimm migrates its own tables whenever a backend is opened, before anything else. With a migration, `open` builds and takes over, and `prepare` does neither. Amends ADR 0044: an import migrates a store that wasn't opened. Amends ADR 0032: a backend says whether its tables are outdated and answers the tenure even then, and a takeover can migrate them. Amends ADR 0023: acquiring a store only creates tables.

A new version builds beside the running one (ADR 0057) and takes over once that one let go (ADR 0058). All of it assumes that both can work on Grimm's own tables, such as the one that holds the events. But a release of Grimm may change those tables, and until now it did so as the first thing it did, while the running version still used them. If that version couldn't live with the change, it broke in the middle of a deploy. It also couldn't be started again, as an older Grimm refuses tables that are newer than it knows. So a deploy that was meant to change nothing for the running version could end it.

A store whose tables are those of an older release is **outdated**. Such a store is left alone until the running version let go of it.

- **`Store.prepare` builds nothing.** It checks what it can without reading those tables: the event model, the extensions, and that the tables aren't newer than it knows. It reports `Signal.Startup.Postponed`, and the application reports healthy.
- **`Prepared.open` does everything.** One node gets the right to build, waits for the running version as before, migrates, builds and takes the store over. The other nodes join it.
- **A schema without tables has no running version.** `prepare` creates them and builds, as before. Opening a backend only ever does that. It never changes tables that are there.

So nobody serves for as long as the migration and the build take. That is the price of a release of Grimm that changes its tables, and the guide says how to keep it small: deploy it alone, without a change to a read model, so that there is nothing to build.

## The migration ends the tenure of the version before

The running version may not have let go when `open` stops waiting for it. It must not write to tables it doesn't know. So the migration runs in a transaction that also begins the next tenure. No other write runs beside that transaction, and every write after it first compares the number of the tenure and is refused as `Defect.Replaced`, like that of any replaced version. If the migration fails, the tenure doesn't begin either, and the running version goes on.

But the new version hasn't built anything by then, and the store says that it holds it. A node of it that starts at that moment would find its own fingerprint, open at once, and serve read models that aren't there.

**So the new version holds that tenure as unbuilt,** under a fingerprint derived from its own. The build runs in it, and the takeover ends it with the tenure that the version serves in. The number rises by two.

- Another node of the same version recognizes the fingerprint and goes on from there. If the node that migrated died, the next one that gets the right to build finds the tables migrated, and builds.
- A node that starts then builds in `prepare` again, because the tables are no longer outdated.
- Every other version that was prepared before is refused as `Defect.Overtaken`, as after any takeover.
- Nobody has a store open in that tenure, so nobody is waited for.

`Signal.Startup.Migrated` reports it, and whether the version before had let go. The `Signal.Startup.TakenOver` that follows is about the unbuilt tenure, which is always vacated.

## What can be refused is refused before the migration commits

Once the migration is committed, an older Grimm can't open the store anymore. A start that is only refused afterwards would leave nobody to serve. So the transaction that migrates also judges the tags, compares the fingerprints of the read models and registers those that are to be built. `Defect.Retagged`, `Defect.Unversioned` and `Defect.InUse` are raised there, and undo the migration.

What is left can only fail while events are folded, as `Defect.Unfoldable`, or because the database fails. Then the way on is a node that builds with this Grimm, and not the version before.

## What may never change

An older release has to read two things on tables that a newer one migrated: the number of the tenure, to be refused, and the internal version of the tables, to refuse to start. A newer release has to find the tenure and the locks of an older one before it migrates. So the tables `tenure` and `meta` and the names of the locks keep their form in every release. A test on Postgres holds the two tables to it.

## On Postgres

- **All migrations that a store lacks run in that one transaction,** whatever release it comes from. Statements that can't run in a transaction, such as `CREATE INDEX CONCURRENTLY`, can't be used. Since nobody serves then, nothing would be won by them.
- **A migration waits for nothing longer than a takeover does** (ADR 0057): for the writes that run already as long as an append waits, and for a lock on a table half as long. If a process froze in a transaction, or a long query reads one of the tables, `open` fails as `Defect.LockTimeout`, and can be called again.
- **Whether a table exists is read from `pg_class`.** `to_regclass` answers from a cache of the session. A node that waited for another one to create the schema didn't see its tables.

## An import migrates as well

An import that failed leaves a schema with empty tables (ADR 0044), and the next one may come with a newer Grimm. Opening the backend no longer migrates them, so the import does, in a transaction of its own before the history. It is refused first if the store was opened before, and then nothing is migrated.

## Alternatives

- **Migrate, build and take over in one transaction.** The store would never be in between, and a build that fails would leave the version before in place. But the build folds the whole history. A transaction of that length keeps Postgres from vacuuming anything in the database, a failure at the end loses all of it, and a running version that didn't let go would hang on every append instead of being refused.
- **Begin the tenure of the new version with the migration, and mark it as unbuilt in the table.** That says it more plainly than a second fingerprint, but adds a column to the one table that may never change.
- **Keep the number, and only complete the tenure after the build.** The number tells the nodes of a build apart from those of the next one. A node that lost the right to build without noticing could go on writing beside the one that completed it.
- **Migrate and take over at once if nothing is to be built.** That is one tenure less, for a second way to take over. An empty build takes a few statements.
- **Migrate in `prepare` if the running version can live with it,** such as with a new table. Whoever writes a migration would have to know what every older release does with the tables, and a mistake shows up in somebody's deploy. All migrations so far were of that kind, so it would be a shorter pause for those. It can be added later, for one migration at a time.
- **Try the migration in `prepare` and roll it back,** to see that it works. It would hold the same locks as the real one, against a version that serves.
- **Judge the declarations in `prepare`,** with statements that know the older tables. Each release would have to read the tables of every release before it.
- **Take the right to build in `prepare`,** as without a migration. The other nodes would learn nothing from it, as every node is healthy at once either way, and a node that is prepared and forgotten would hold up the others for nothing.

## Consequences

- **A release of Grimm that changes its tables can be deployed like any other,** with a pause as long as the migration and the build.
- **There is no way back once it migrated.** The version before can't open the store with its old Grimm (`Defect.UnknownSchemaVersion`). Its code can, if it is built with the new one.
- **A mistake in a declaration shows later.** Without a migration, `prepare` refuses it while the old nodes serve. With one, `open` does, after they were stopped. They can be started again then, as nothing was migrated.
- **Every node is healthy at once,** as none of them builds before it is opened. There is no need to start one of them first.
- **A running version that didn't let go may fail to read** once the tables changed. Its writes are refused, and a command or a runner that fails asks for the tenure and ends as `Defect.Replaced`.
- **While a migration runs, the appends of such a version wait,** and may end as `Defect.LockTimeout`.
- **The tables of this release are outdated for every store from before ADR 0057,** as that decision added a column. A store from before there were tenures has none to compare. Its nodes neither occupy anything nor notice that they were replaced, so they have to be stopped before the first new node opens it, as ADR 0056 says.
