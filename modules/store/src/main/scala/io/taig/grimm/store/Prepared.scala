package io.taig.grimm.store

import io.taig.grimm.EventModel

/** A store that [[Store.prepare]] made ready to open: every read model of its event model is built, or another node of
  * its application version builds them. The application version that holds the store by then, if another one does,
  * still reads and writes, and knows nothing of it (ADR 0058). Either open it or release it: a node that built keeps
  * the other nodes of its version waiting until it did one of them.
  */
final class Prepared[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?]] private[store] (opening: F[Store[F, X]]):
  /** The store, ready to serve until this prepared one is released, once its application version holds it:
    *
    *   - If it does already, at once.
    *   - If another node of it has the right to build, once that one took the store over. If that one gives up or dies,
    *     this one, or yet another node, builds the read models and goes on as follows.
    *   - Otherwise it waits until every store of the version that holds it is closed, or its process is gone, which it
    *     reports as a [[Signal.Startup.Waiting]]. It folds what that version appends meanwhile. After
    *     [[Store.Settings.handover]], it goes on anyway. Then it takes the store over, in one transaction (ADR 0057),
    *     and reports a [[Signal.Startup.TakenOver]].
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
    *      automation that isn't declared, so one added again later starts at the head
    *   1. records the [[Tagging]] of every declared event type, which the next version is held to
    *   1. frees the runner lock, and begins the tenure of this version
    *
    * From then on, every write of a store that was opened by the version before is refused as a [[Defect.Replaced]],
    * and its runners stop for good. It reports that once, as a [[Signal.Tenure.Replaced]]: its process has to go out of
    * service, and must not be started again, as it would take the store back.
    *
    * If anything of it fails, the store is as it was, and the version that holds it goes on, if it is still there. What
    * was built is kept, so it can be opened again. Only if yet another version took the store over since it was
    * prepared, that is a [[Defect.Overtaken]] each time. Opening it again once it is open gives another store of the
    * same tenure.
    */
  val open: F[Store[F, X]] = opening
