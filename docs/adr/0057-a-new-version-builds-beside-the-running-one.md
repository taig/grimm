# A new version builds beside the running one, and takes the store over in one transaction

Implements #146. Supersedes ADR 0010, under which a deploy stops the old nodes, and is down until the new ones have built. Amends ADR 0056, whose takeover came before everything else, so that a start could fail after it, and waited for running writes without a limit. Amends ADR 0018, under which a version that was built but never made current is held to its fingerprint. Amends ADR 0026: the erasure runner may be moved back, and it reaches a read model that wasn't declared for a while once it is declared again. Amends ADR 0031 and ADR 0032: a start registers in the takeover's transaction, and the port has what a build and a takeover need. Amends ADR 0044: a half built read model doesn't say that a store was opened. Amended by ADR 0058, under which a store is prepared and then opened: the build comes in the first step, and the takeover in the second, once the nodes of the version before let go of the store. The node that built keeps the right to build until then, the others don't wait for it before they are opened, and a takeover that failed can be tried again without another build. `building` became `node` on the port. Amended by ADR 0059, under which a release of Grimm that changes its own tables doesn't build beside the running version, but migrates and builds once that one let go. Amended by ADR 0066, under which a takeover doesn't free the runner lock, as each tenure has its own. Amended by ADR 0070: an event that an automation was handling at the takeover counts as crashed only if the old version still ran.

A store is held by one application version at a time (ADR 0056), and that stays. But until now, a new version took the store over first and built its read models then, one after another, each made current in a transaction of its own. Nobody could write for as long as that took, and a start that failed halfway left some read models replaced and others not, with the version before already refused.

Now a start that finds another version's fingerprint in the store, or none, does two things.

**It builds beside the running version.** Every declared read model version that isn't current gets its table, is caught up to the head in batches, gets its indexes, and is caught up again until it is at most a batch behind. The running version appends, reads and runs its runners meanwhile, and folds nothing into what is built. A current read model that every append is to fold into from the takeover on is caught up with them. It may lag behind if it was asynchronous until now, and every append would wait while the takeover folds the rest. The running version's runner may move the same checkpoint meanwhile, which does no harm: each batch is folded once, by whoever comes first.

**Then it takes the store over in one transaction,** which holds the store-wide lock and which no other write runs beside. It folds what was appended since, makes the declared versions current, drops those they replace, registers the automations and the erasure runner, forgets those that are no longer declared, records the taggings, frees the runner lock, and begins the tenure. If any of it fails, none of it happened, and the running version goes on.

A start that finds its own fingerprint does none of this. It opens at once, even while another version builds.

#146 reports a trial of this order of steps, made before it was implemented here: with 196,000 events on Postgres 18, while eight clients wrote all the time, two read models took 5 s to build and the takeover took 0.2 s. No change was lost.

## The takeover trusts the store, not the build

Only one node builds at a time, under a lock of its own. The other nodes of the new version wait for it, find their own fingerprint once they get the lock, and open. The lock saves work, but nothing depends on it. It spans many transactions, so on Postgres it is held by a session, and whoever loses the connection loses the lock without noticing. So:

- Every transaction of a build compares the tenure with the one the build began in, as `Tenured` does for an open store. If yet another version took the store over in between, the start is refused as `Defect.Overtaken`. If it was another node of its own version, it joins that one's tenure.
- The takeover reads in its own transaction which versions are stored, with which fingerprint and which checkpoint, and folds from there. Rows and checkpoints move together, so it doesn't matter who folded them.

## A build that didn't make it is dropped

A version that was built but never became current is worth nothing to the next start: it may be another declaration, and it may show someone who was erased since. A start that fails drops what it built, and the next one drops whatever a node that died left behind. So its fingerprint is never compared, and a read model may change as often as it takes until a deploy succeeds, without a new version each time.

## Erasures are repeated from where the build began

The running version's erasure runner doesn't know the read models that are built beside it. If someone is erased while they are built, the rows they have so far keep the values that were readable then. So the takeover moves the erasure runner back to the checkpoint it had before the build revealed its first event, and it erases again whatever was erased since. It is the checkpoint that counts, and not the head: an erasure event that was appended before the build, but handled during it, comes before the head. Until the runner is there again, the new rows show those people, as they do after every erasure event (ADR 0014). Erasing twice changes nothing.

**A read model that nobody declared for a while** has the same problem over a longer time. It stays stored as it is (ADR 0026), and when a later version declares it again, it is current, with the right fingerprint. It misses events, which a catch-up fixes, but also every erasure of that time. So a store now keeps which versions the application version that holds it declares, as `maintained`. A current version that isn't is caught up in the build, and the erasure runner starts over from the start. Its checkpoint alone can't tell: an inline version is behind the head whenever the last events were of other types.

## What a takeover doesn't wait for

Every append waits for a takeover, so a takeover waits for nothing without a limit. If something isn't free in time, it fails as `Defect.LockTimeout`, and nothing of it happened. On Postgres:

- **It waits for the writes that run already as long as an append waits for the store-wide lock** (`PostgresConfig.lockTimeout`). A runner may take some seconds for a batch in good health. But a process that froze in its transaction, with its connection still alive, never ends it. The takeover first waits for the transactions that read the tenure, which holds up only runners, and asks for the store-wide lock after that. So the running version goes on appending while a takeover waits for one of its runners.
- **Once it has both locks, it waits for any other one half as long.** Replacing a view and dropping a table waits for whoever reads them, and the application's own SQL may read for hours. Every append would wait along. So it gives up before the first append does.

Only an import is waited for as long as it takes, which may be hours. It writes to a store that no version holds yet, so nobody else appends. A start waits for it before it builds, and holds nothing meanwhile.

If the application's own objects depend on what is to be replaced, `Defect.InUse` is raised before anything is built, and again in the takeover for those that were created since.

## The port

- `building` is held by the node that builds. On Postgres it is an advisory lock on a connection of its own, because a pool of one connection could never build otherwise. A node asks for it every tenth of a second instead of waiting in Postgres, as a statement that waits can't be cancelled.
- `idle` waits until no append runs, however long that takes. It is there for an import.
- A transaction can `index` a version and `discard` one that isn't current. `register` refuses what is in use.
- `replace` is an operation of a takeover alone. So are reading the registry, saying which versions are `maintained`, and freeing the runner lock.

`Takeover` holds all of this in the store, for every backend, and is tested through the store.

## Alternatives

- **Building on a copy of the database,** as `docs/operations.md` recommended to learn how long it takes. The copy lacks what is appended meanwhile, and moving it back is the same problem again.
- **Letting the running version fold into the new read models as well.** It would need the new version's code.
- **Keeping the version that is replaced,** for a quick rollback. Nobody would fold into it or erase from it. A rollback builds beside the running version, too, so it takes time but no downtime.
- **Going on with a half built version** instead of dropping it, if its fingerprint is the same. It would need the erasure runner's checkpoint from when it was begun, kept with it. A build that is worth resuming is worth getting right first.
- **Setting the erasure runner back to the start after every build.** That needs no checkpoint, but repeats every erasure there ever was at every deploy, each of which rebuilds rows under the store-wide lock.
- **Building an undeclared read model anew** when it is declared again. The runner wouldn't have to start over, but its table would have to go while the application's own SQL may still read it, and most of its rows are right.
- **Trying the takeover again when a lock isn't free.** Appends would wait again and again, for as long as somebody reads. A start that fails tells the operator what to look for.

## Consequences

- **A deploy needs no downtime for building.** Appends wait for the takeover, and the version before is refused after it. How requests get from its nodes to the new ones without one failing is #147.
- **A start fails before it takes the store over, or not at all.** The old version doesn't have to be started again to go on.
- **Building needs room for both versions** of a read model, and it takes load from the running version: it reads the history and writes rows.
- **An automation keeps its checkpoint over a takeover,** so the new version goes on where the old one stopped. The one event it was handling then is handled again, as after any crash (ADR 0004).
- **An index is created in one statement** while its version isn't current, so nobody waits for it.
- **What a start reports comes after the takeover.** `Signal.Startup.Undeclared` is reported by the start that took the store over, no longer by every one.
- **Grimm's own migrations still run before the build,** when the backend is opened. A migration that the running version can't live with is #148.
- **The first start with this Grimm** finds no version marked as maintained, so its erasure runner starts over, once.
- **An import isn't refused for what a dead node left half built.** A store was opened once it has a tenure, or an erasure runner in its registry if it is older than tenures.
- **From ADR 0010, this stays:** one code version writes at a time, each read model has exactly one current version, which its view shows, and an automation that is removed and added again starts at the head. An event is folded into a row only if its position is above the row's.
