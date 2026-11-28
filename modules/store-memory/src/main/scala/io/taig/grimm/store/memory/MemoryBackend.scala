package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.Concurrent
import cats.effect.Ref
import cats.effect.std.Mutex
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.StoredEvent

import java.util.UUID

/** The backend that keeps its events in memory, as the same JSON a Postgres backend stores, under the same guarantees:
  * one store-wide lock per append, positions in commit order, conditions checked under the lock and unique ids.
  *
  * Every append leaves a gap before its first position, as a rolled back Postgres transaction does, so code that counts
  * positions instead of comparing them fails here too.
  */
final class MemoryBackend[F[_]] private (state: Ref[F, MemoryBackend.State], lock: Mutex[F])(using F: Concurrent[F])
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
        val ids = events.map(_.id)
        ids.find(id => current.ids.contains(id) || ids.count(_ == id) > 1) match
          case Some(duplicate) => F.raiseError(Defect.DuplicateId(duplicate))
          case None            =>
            if condition.exists(condition => current.events.exists(condition.selects)) then
              F.pure(Left(Backend.Conflict))
            else
              val appended =
                events.zipWithIndex.map((event, index) => event.at(Position(current.head.value + index + 2)))
              state.set(current.append(appended)).as(Right(appended.map(_.position)))

object MemoryBackend:
  /** A backend that holds no events. */
  def apply[F[_]](using Concurrent[F]): F[Backend[F]] =
    (Ref.of[F, State](State(Vector.empty, Set.empty)), Mutex[F]).mapN(new MemoryBackend(_, _))

  final private case class State(events: Vector[StoredEvent], ids: Set[UUID]):
    def head: Position = events.lastOption.fold(Position.start)(_.position)

    def append(appended: NonEmptyList[StoredEvent]): State =
      State(events ++ appended.toList, ids ++ appended.map(_.id).toList)
