package io.taig.grimm.store.memory

import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.Temporal
import cats.effect.std.Mutex
import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.StoredEvent

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What in-memory stores keep, outliving every store acquired over it, as a Postgres schema outlives the nodes that
  * serve it: the events, every read model version with its rows, the store-wide lock, and the key store. Acquiring a
  * store over it again is a deploy: what changed is built before the store serves.
  */
final class MemoryDatabase[F[_]] private (
    private[memory] val state: Ref[F, MemoryDatabase.State],
    private[memory] val lock: Mutex[F],
    val keys: MemoryKeyStore[F]
):
  /** The store of `model` over this database, reporting what acquiring it does to `signals`. */
  def store(using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] =
    Store(model, factory, settings, signals)

  /** How a store opens this database: over its key store, and as a backend over its events and rows. */
  def factory(using Temporal[F]): Backend.Factory[F] =
    Backend.Factory(Resource.pure(keys), (readModels, reveal) => Resource.pure(MemoryBackend(readModels, reveal, this)))

object MemoryDatabase:
  /** A database without events, read models or keys. */
  def empty[F[_]](using Async[F]): F[MemoryDatabase[F]] =
    (
      Ref.of[F, State](
        State(Vector.empty, Set.empty, Map.empty, erasure = None, automations = Map.empty, runnerLock = None)
      ),
      Mutex[F],
      MemoryKeyStore.empty[F]
    )
      .mapN(new MemoryDatabase(_, _, _))

  /** A read model version: its fingerprint, its checkpoint, whether it is current, its rows by key, and why its runner
    * failed, if it hasn't advanced since.
    */
  final private[memory] case class Version(
      fingerprint: Fingerprint,
      checkpoint: Position,
      current: Boolean,
      rows: Map[List[String], Backend.Folded],
      failure: Option[Backend.Failure]
  ):
    /** This version with `rows` replacing its old ones at their keys, folded up to `upTo`. */
    def folded(rows: List[Backend.Folded], upTo: Position): Version =
      copy(
        checkpoint = if upTo > checkpoint then upTo else checkpoint,
        rows = rows.foldLeft(this.rows)((table, folded) => table.updated(folded.row.key, folded))
      )

  /** Everything the database holds: the events in position order, their ids, the read model versions, the erasure
    * runner's registration, the automations registered, by name, and the node holding the runner lock with the time its
    * lease expires, by the clock of `F`, as the database's own clock judges it in Postgres.
    */
  final private[memory] case class State(
      events: Vector[StoredEvent],
      ids: Set[UUID],
      versions: Map[ReadModel.Id, Version],
      erasure: Option[Backend.Erasure],
      automations: Map[String, Backend.Registration],
      runnerLock: Option[(UUID, FiniteDuration)]
  ):
    /** The position of the last event, or the start while there is none. */
    def head: Position = events.lastOption.fold(Position.start)(_.position)

    /** The rows of the read model version `id` at `keys`, those that exist. */
    def rows(id: ReadModel.Id, keys: List[List[String]]): List[Backend.Row] =
      versions.get(id).toList.flatMap(version => keys.distinct.flatMap(version.rows.get).map(_.row))

    /** This state with the version `id` changed by `f`, if it is stored. */
    def version(id: ReadModel.Id)(f: Version => Version): State =
      copy(versions = versions.updatedWith(id)(_.map(f)))
