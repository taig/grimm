package io.taig.grimm.store.memory

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.Temporal
import cats.effect.std.Mutex
import cats.syntax.all.*
import fs2.concurrent.SignallingRef
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.StoredEvent
import io.taig.grimm.store.Tagging
import io.taig.grimm.store.TenureNumber

import java.util.UUID

/** What in-memory stores keep, outliving every store acquired over it, as a Postgres schema outlives the nodes that
  * serve it: the events, every read model version with its rows, the store-wide lock, what the nodes that serve it tell
  * each other, and the key store. Acquiring a store over it again is a deploy: what changed is built before the store
  * serves. A test that opens the next application version while a store of the one before is open waits for
  * [[Store.Settings.handover]], by the effect's clock, unless it closes that one or sets it to zero.
  */
final class MemoryDatabase[F[_]] private (
    private[memory] val state: Ref[F, MemoryDatabase.State],
    private[memory] val lock: Mutex[F],
    private[memory] val nodes: SignallingRef[F, MemoryDatabase.Nodes],
    val keys: MemoryKeyStore[F]
):
  /** The store of `model` over this database, reporting what acquiring it does to `signals`. */
  def store(using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] =
    Store(model, factory, settings, signals)

  /** How a store opens this database: over its key store, and as a backend over its events and rows. */
  def factory(using Temporal[F]): Backend.Factory[F] =
    Backend.Factory(Resource.pure(keys), readModels => Resource.pure(MemoryBackend(readModels, this)))

object MemoryDatabase:
  /** A database without events, read models or keys. */
  def empty[F[_]](using Async[F]): F[MemoryDatabase[F]] =
    (
      Ref.of[F, State](
        State(
          Vector.empty,
          Set.empty,
          Map.empty,
          registry = Map.empty,
          entries = Map.empty,
          taggings = Map.empty,
          tenure = None
        )
      ),
      Mutex[F],
      SignallingRef.of[F, Nodes](Nodes(open = Set.empty, builder = None, tenures = Map.empty, runners = Map.empty)),
      MemoryKeyStore.empty[F]
    )
      .mapN(new MemoryDatabase(_, _, _, _))

  /** The nodes that have the database `open`, and what they tell each other, each by its id: which one has the right to
    * build, with the application version that it builds, the number of the tenure that each one with an open store
    * occupies, and which one holds the runner lock of each tenure.
    */
  final private[memory] case class Nodes(
      open: Set[UUID],
      builder: Option[(UUID, Fingerprint)],
      tenures: Map[UUID, TenureNumber],
      runners: Map[TenureNumber, UUID]
  ):
    /** These nodes and the one known by `id`, which holds nothing yet. */
    def including(id: UUID): Nodes = copy(open = open + id)

    /** These nodes without the one known by `id`. */
    def without(id: UUID): Nodes =
      Nodes(
        open - id,
        builder.filterNot((holder, _) => holder == id),
        tenures.removed(id),
        runners.filterNot((_, holder) => holder == id)
      )

    /** Whether any of them occupies the tenure numbered `tenure`. */
    def occupied(tenure: TenureNumber): Boolean = tenures.valuesIterator.contains(tenure)

  /** A read model version: its fingerprint, whether it is current and maintained, and its rows by key. Its checkpoint
    * is its registration in the registry.
    */
  final private[memory] case class Version(
      fingerprint: Fingerprint,
      current: Boolean,
      maintained: Boolean,
      rows: Map[List[String], Backend.Folded]
  ):
    /** This version with `rows` replacing its old ones at their keys. */
    def folded(rows: List[Backend.Folded]): Version =
      copy(rows = rows.foldLeft(this.rows)((table, folded) => table.updated(folded.row.key, folded)))

  /** Everything the database holds: the events in position order, their ids, the read model versions, the registry of
    * every checkpoint, each read model version's among them, the entries of each runner by their keys, the tagging
    * recorded for each event type, and the tenure of the application version that holds the store.
    */
  final private[memory] case class State(
      events: Vector[StoredEvent],
      ids: Set[UUID],
      versions: Map[ReadModel.Id, Version],
      registry: Map[RunnerId, Backend.Registration],
      entries: Map[RunnerId, Map[Backend.Entry.Key, Backend.Entry]],
      taggings: Map[String, Tagging],
      tenure: Option[Backend.Tenure]
  ):
    /** The position of the last event, or the start while there is none. */
    val head: Position = events.lastOption.fold(Position.start)(_.position)

    /** Every read model version stored, as a backend answers them. */
    def stored: List[Backend.Version] =
      versions.toList.map((id, version) =>
        Backend.Version(id, version.fingerprint, version.current, version.maintained)
      )

    /** Every event type whose tagging was recorded, and whether there is an event of it. */
    def eventTypes: List[Backend.EventType] =
      taggings.toList.map((name, tagging) =>
        Backend.EventType(name, tagging, holds = events.exists(_.eventType == name))
      )

    /** The events `query` selects whose positions are after `after` and at most `upTo`, in position order. */
    def events(query: Query, after: Position, upTo: Position): Vector[StoredEvent] =
      events.filter: event =>
        event.position > after && event.position <= upTo && query.matches(event.eventType, event.tags)

    /** The rows of the read model version `id` at `keys`, those that exist, each once. */
    def rows(id: ReadModel.Id, keys: List[List[String]]): List[Backend.Row] =
      versions.get(id).toList.flatMap(version => keys.distinct.flatMap(version.rows.get).map(_.row))

    /** The entries of `runner`, as a backend answers them. */
    def entries(runner: RunnerId, limit: Option[Int]): List[Backend.Entry] =
      val due = entries.get(runner).toList.flatMap(_.values).sortBy(entry => (entry.due, entry.key))
      limit.fold(due)(due.take)

    /** This state with the entries of `runner` changed by `change`. */
    def entered(runner: RunnerId)(
        change: Map[Backend.Entry.Key, Backend.Entry] => Map[Backend.Entry.Key, Backend.Entry]
    ): State =
      copy(entries =
        entries.updatedWith(runner)(stored => Some(change(stored.getOrElse(Map.empty))).filter(_.nonEmpty))
      )

    /** This state with the version `id` changed by `change`, if it is stored. */
    def version(id: ReadModel.Id)(change: Version => Version): State =
      copy(versions = versions.updatedWith(id)(_.map(change)))

    /** This state without the read model versions whose ids are `dropped`, and without their registrations. */
    def dropped(dropped: ReadModel.Id => Boolean): State =
      copy(
        versions = versions.filterNot((id, _) => dropped(id)),
        registry = registry.filterNot:
          case (RunnerId.ReadModel(id), _) => dropped(id)
          case _                           => false
      )

    /** This state with the registration of the read model version `id` changed by `change`, if it is registered. */
    def registration(id: ReadModel.Id)(change: Backend.Registration => Backend.Registration): State =
      copy(registry = registry.updatedWith(RunnerId.ReadModel(id))(_.map(change)))
