package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.Concurrent
import cats.effect.Ref
import cats.effect.std.Mutex
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.StoredEvent

import java.util.UUID

/** The backend that keeps its events and read model rows in memory, as the same JSON a Postgres backend stores, under
  * the same guarantees: one store-wide lock per append, positions in commit order, conditions checked under the lock,
  * unique ids, and inline read models folded in the same commit as the append, or not at all.
  *
  * Every append leaves a gap before its first position, as a rolled back Postgres transaction does, so code that counts
  * positions instead of comparing them fails here too.
  */
final class MemoryBackend[F[_]] private (
    readModels: List[Backend.ReadModel],
    state: Ref[F, MemoryBackend.State],
    lock: Mutex[F]
)(using F: Concurrent[F])
    extends Backend[F]:
  override def head: F[Position] = state.get.map(_.head)

  override def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent] =
    Stream
      .eval(state.get)
      .flatMap: state =>
        Stream.emits(state.events.filter: event =>
          event.position > after && event.position <= upTo && query.matches(event.eventType, event.tags))

  override def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]] =
    lock.lock.surround:
      state.get.flatMap: current =>
        Defect.DuplicateId.among(events.map(_.id), current.ids.contains) match
          case Some(duplicate) => F.raiseError(duplicate)
          case None            =>
            if condition.exists(condition => current.events.exists(condition.selects)) then
              F.pure(Left(Backend.Conflict))
            else
              val appended =
                events.zipWithIndex.map((event, index) => event.at(Position(current.head.value + index + 2)))
              // Every fold succeeds before anything is set, so a failing one leaves the store as it was
              readModels
                .filter(_.inline)
                .traverse: readModel =>
                  val routed = current.rows(readModel.id, appended.toList.flatMap(readModel.routes))
                  readModel.fold(routed, appended.toList).tupleLeft(readModel.id)
                .liftTo[F]
                .flatMap: folded =>
                  state.set(current.append(appended, folded)).as(Right(appended.map(_.position)))

  override def get(id: ReadModel.Id, key: List[String]): F[Option[Json]] =
    state.get.map(_.tables.get(id).flatMap(_.get(key)).map(_.state))

object MemoryBackend:
  /** A backend that holds no events, and keeps the rows of `readModels`. */
  def apply[F[_]](readModels: List[Backend.ReadModel])(using Concurrent[F]): F[Backend[F]] =
    (Ref.of[F, State](State(Vector.empty, Set.empty, Map.empty)), Mutex[F]).mapN(new MemoryBackend(readModels, _, _))

  final private case class State(
      events: Vector[StoredEvent],
      ids: Set[UUID],
      tables: Map[ReadModel.Id, Map[List[String], Backend.Row]]
  ):
    def head: Position = events.lastOption.fold(Position.start)(_.position)

    /** The rows of the read model `id` at `keys`, those that exist. */
    def rows(id: ReadModel.Id, keys: List[List[String]]): List[Backend.Row] =
      tables.get(id).toList.flatMap(table => keys.distinct.flatMap(table.get))

    /** This state with `appended`, and with the rows each read model `folded` replacing its old ones. */
    def append(appended: NonEmptyList[StoredEvent], folded: List[(ReadModel.Id, List[Backend.Row])]): State =
      val updated = folded.foldLeft(tables):
        case (tables, (id, rows)) =>
          tables.updated(
            id,
            rows.foldLeft(tables.getOrElse(id, Map.empty))((table, row) => table.updated(row.key, row))
          )
      State(events ++ appended.toList, ids ++ appended.map(_.id).toList, updated)
