# Operating a store

How to deploy, roll back and size a Grimm store on Postgres. Grimm v0 lets one code version write to a store at a time
(ADR 0010), and most of what follows comes from that.

## Deploying

A deploy has downtime: stop every node of the old version, then start the new ones.

1. **Stop every old node:** the ones that serve requests and the ones that run the runners (`store.runners`). Wait
   until all of them have released the store. Grimm doesn't detect two code versions running against one store, and
   nothing else keeps them apart. Grimm is correct only while every node runs the same code: an old node running beside
   a new one can't read the event versions the new code writes, and still folds into the read model versions it
   declares, which the new code dropped.
2. **Start the new nodes.** Acquiring the store does everything a deploy needs before the node serves:
   - It applies Grimm's own forward-only migrations to the schema, under a lock that only one node holds at a time.
   - It builds every read model version that is new, folding every event that version handles, and catches every other
     version up to the head. Each batch is reported as `Signal.Startup.BuildProgress`.
   - It makes each declared version current: its view now shows the new version, and the version it replaces is
     dropped. A read model whose declaration changed without a new version is refused as `Defect.Unversioned`, and a
     view or table that your own database objects depend on is refused as `Defect.InUse`, naming them. Grimm never
     drops them for you.
   - It registers every automation that is new at the head, so it handles only events appended from now on, and
     forgets every automation the new code no longer declares.

   The downtime lasts from stopping the last old node until the first new node finishes building. A new version of a
   large read model can take a while: build it before the deploy on a copy of the database to know how long.

Automations are at least once (ADR 0004). An event an automation was handling when its node stopped is handled again
after the deploy, so it may call its port again.

## Rolling back

A rollback is a deploy of the old code, with the same downtime. Grimm keeps no read model version for a rollback, so the
old code builds its versions again from the events, as a deploy of new code would.

A rollback can't undo what the new code wrote:

- **Event versions.** Upcasters only read old versions forward. Once the new code has appended an event at a version
  the old code doesn't know, the old code can't decode it (`Defect.Undecodable`), and a rollback past that point needs
  a release of the old code that knows the new version.
- **Automations.** An automation the new code added is forgotten by the old code, and starts at the head again when it
  is deployed once more: it never handles what was appended in between. An automation the new code removed starts at
  the head when the old code declares it again.
- **Grimm's own schema.** A Grimm release that migrated the schema can't be rolled back to an older Grimm: the older one
  refuses to start on tables newer than it knows (`Defect.UnknownSchemaVersion`).
- **Everything outside the store.** Mails sent, requests made of ports, and anything your own code did are not undone.

## Sizing the database's connection limit

Every node that acquires a store opens two pools of its own (ADR 0005), set in `PostgresConfig`:

- the store's pool, of `poolSize` connections (10 by default), which serves commands, reads, lookups, waits and the
  runners
- the key store's pool, of `keyPoolSize` connections (2 by default), kept apart so an append that holds the store-wide
  lock can always fetch its keys, even while every connection of the store's pool waits for that lock

Your application connects to the same database with pools of its own, for its tables and any SQL over the read models'
views. Grimm shares no connection with them. So the database's `max_connections` has to hold, at once:

```
nodes × (poolSize + keyPoolSize)
+ every pool of your application, on every node
+ whatever else connects: migrations, consoles, monitoring, backups
+ superuser_reserved_connections (3 by default)
```

For example, three nodes with the defaults, each with an application pool of 10, need 3 × (10 + 2) + 3 × 10 + 3 = 69
connections before anything else connects. Postgres allows 100 by default.

Count the nodes as they run during a deploy. Old and new nodes don't overlap, so a deploy needs no more connections than
the larger of the two versions.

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
