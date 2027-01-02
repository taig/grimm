package io.taig.grimm.store

import io.taig.grimm.EventModel

/** A store that [[Store.prepare]] made ready to open: every read model of its event model is built, or another node of
  * its application version builds them, or none does yet, because Grimm's own tables have to be migrated first. The
  * application version that holds the store by then, if another one does, still reads and writes, and knows nothing of
  * it (ADR 0058). Either open it or release it: a node that built keeps the other nodes of its version waiting, and
  * those that prepare yet another version, until it did one of them.
  */
final class Prepared[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]] private[store] (opening: F[Store[F, X]]):
  /** The store, ready to serve until this prepared one is released, once its application version holds it:
    *
    *   - If it does already, at once.
    *   - If another node of it has the right to build, once that one took the store over. If that one gives up, dies or
    *     loses its connection, this one, or yet another node, builds the read models and goes on as follows. If one of
    *     yet another version has it, which only happens if this one lost it or never asked for it, it is waited for in
    *     the same way, and reported as a [[Signal.Startup.Blocked]].
    *   - Otherwise it waits until every store of the version that holds it is closed, or its process is gone, which it
    *     reports as a [[Signal.Startup.Waiting]]. It folds what that version appends meanwhile. After
    *     [[Store.Settings.handover]], it goes on anyway. Then it takes the store over, in one transaction (ADR 0057),
    *     and reports a [[Signal.Startup.TakenOver]].
    *   - If preparing it was [[Signal.Startup.Postponed]], the first node to be opened waits in the same way, migrates
    *     Grimm's own tables, reports a [[Signal.Startup.Migrated]], builds the read models as [[Store.prepare]] says,
    *     and takes the store over then. Nobody serves meanwhile (ADR 0059).
    *
    * What the takeover does, once every write that runs already has ended, and before any other one goes on:
    *
    *   1. folds what was appended since, makes each declared version current and drops the version it replaces,
    *      reporting each one that wasn't current as a [[Signal.Startup.Built]]
    *   1. reports every stored version of a read model that isn't declared, as a [[Signal.Startup.Undeclared]], and
    *      keeps it
    *   1. registers the erasure runner for what the event model's erasure event types erase at the start, unless it is
    *      registered, and deletes the registration of any other erasure runner, so declaring an erasure event type to
    *      erase anything else starts from the start. One that is registered goes back to where it was when the build
    *      began, as what was built since may still show whom it erased
    *   1. registers every declared automation that isn't registered at the head, so it ignores what came before, keeps
    *      the checkpoint of one that is, whatever changed in its declaration, and deletes the registration of every
    *      automation that isn't declared, with what it set aside, so one added again later starts at the head
    *   1. registers every declared job that isn't registered, which begins with whatever is open, and deletes the
    *      registration of every job that isn't declared, with what it knows of the rows that failed
    *   1. records the [[Tagging]] of every declared event type, which the next version is held to
    *   1. begins the tenure of this version, which has a runner lock of its own
    *
    * From then on, or from the migration on if there is one, every write of a store that was opened by the version
    * before is refused as a [[Defect.Replaced]], and its runners stop for good. It reports that once, as a
    * [[Signal.Tenure.Replaced]]: its process has to go out of service, and must not be started again, as it would take
    * the store back.
    *
    * If anything of it fails, the store is as it was, and the version that holds it goes on, if it is still there. If
    * something it waits for isn't free in time, such as a view that is still read, or a write of a process that froze,
    * that is a [[Defect.LockTimeout]]. What was built is kept, so it can be opened again, even if this node lost its
    * connection to the store meanwhile. Only if yet another version took the store over since it was prepared, that is
    * a [[Defect.Overtaken]] each time. Opening it again once it is open gives another store of the same tenure.
    *
    * It can be cancelled as long as its version doesn't hold the store, and is tried again like one that failed.
    *
    * A migration is one transaction as well. Whatever [[Store.prepare]] refuses before it builds is refused in it, and
    * leaves the tables as they were. Once it is done, no older release of Grimm can open the store anymore. If building
    * fails after that, the version before doesn't come back, and nobody serves until this one, or a later one, is
    * opened, which builds anew.
    */
  val open: F[Store[F, X]] = opening
