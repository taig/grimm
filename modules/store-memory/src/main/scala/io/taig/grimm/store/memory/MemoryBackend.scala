package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.Concurrent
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

/** The backend that keeps its events and read model versions in a [[MemoryDatabase]], as the same JSON a Postgres
  * backend stores, under the same guarantees: one store-wide lock per append, positions in commit order, conditions
  * checked under the lock, unique ids, and inline read models folded in the same commit as the append, or not at all.
  *
  * Every append leaves a gap before its first position, as a rolled back Postgres transaction does, so code that counts
  * positions instead of comparing them fails here too. Every change to the database takes the lock, so a catch-up is
  * never lost to an append that read the database before it.
  */
final class MemoryBackend[F[_]] private (readModels: List[Backend.ReadModel], database: MemoryDatabase[F])(using
    F: Concurrent[F]
) extends Backend[F]:
  private val state = database.state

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
    database.lock.lock.surround:
      state.get.flatMap: current =>
        Defect.DuplicateId.among(events.map(_.id), current.ids.contains) match
          case Some(duplicate) => F.raiseError(duplicate)
          case None            =>
            if condition.exists(condition => current.events.exists(condition.selects)) then
              F.pure(Left(Backend.Conflict))
            else
              val appended =
                events.zipWithIndex.map((event, index) => event.at(Position(current.head.value + index + 2)))
              val last = appended.last.position
              // Every fold succeeds before anything is set, so a failing one leaves the store as it was
              readModels
                .filter(readModel => readModel.inline && appended.exists(readModel.handled))
                .traverse: readModel =>
                  val routed = current.rows(readModel.id, appended.toList.flatMap(readModel.routes))
                  readModel.fold(routed, appended.toList).tupleLeft(readModel.id)
                .liftTo[F]
                .flatMap: folded =>
                  val stored = current.copy(
                    events = current.events ++ appended.toList,
                    ids = current.ids ++ appended.map(_.id).toList
                  )
                  val updated = folded.foldLeft(stored):
                    case (state, (id, rows)) => state.version(id)(_.folded(rows, last))
                  state.set(updated).as(Right(appended.map(_.position)))

  override def get(id: ReadModel.Id, key: List[String]): F[Option[Json]] =
    state.get.map(_.versions.get(id).flatMap(_.rows.get(key)).map(_.row.state))

  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Json],
      limit: Option[Int]
  ): F[List[Backend.Row]] =
    readModels
      .find(_.id == id)
      .flatMap(_.lookup(lookup))
      .liftTo[F](IllegalStateException(s"The read model ${id.show} has no lookup $lookup"))
      .flatMap: lookup =>
        state.get.map: current =>
          val rows =
            current.versions.get(id).toList.flatMap(_.rows.values).filter(MemoryBackend.matches(lookup, arguments))
          val ordered = rows.map(_.row).sortBy(_.key)(using Backend.keys)
          limit.fold(ordered)(ordered.take)

  override def versions: F[List[Backend.Version]] =
    state.get.map(_.versions.toList.map: (id, version) =>
      Backend.Version(id, version.fingerprint, version.checkpoint, version.current))

  override def register(readModel: Backend.ReadModel): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        if current.versions.contains(readModel.id) then current
        else
          val version = MemoryDatabase.Version(readModel.fingerprint, Position.start, current = false, Map.empty)
          current.copy(versions = current.versions.updated(readModel.id, version))

  override def catchUp(readModel: Backend.ReadModel, upTo: Position): F[Unit] =
    database.lock.lock.surround:
      state.get.flatMap: current =>
        current.versions
          .get(readModel.id)
          .liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered"))
          .flatMap: version =>
            val events = current.events.filter(event => event.position > version.checkpoint && event.position <= upTo)
            val routed = current.rows(readModel.id, events.toList.flatMap(readModel.routes))
            readModel
              .fold(routed, events)
              .liftTo[F]
              .flatMap(rows => state.set(current.version(readModel.id)(_.folded(rows, upTo))))

  override def replace(readModel: Backend.ReadModel): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        val kept = current.versions.filter((id, _) => id.name != readModel.id.name || id == readModel.id)
        current.copy(versions = kept).version(readModel.id)(_.copy(current = true))

object MemoryBackend:
  /** Whether `row` holds, in the column of each of `lookup`'s filters, what that filter's kind matches its argument
    * with.
    */
  private def matches(lookup: Backend.Lookup, arguments: List[Json])(row: Backend.Folded): Boolean =
    lookup.filters
      .zip(arguments)
      .forall: (filter, argument) =>
        filter.kind match
          case io.taig.grimm.Lookup.Kind.Equal => row.columns.get(filter.column).contains(argument)

  /** A backend over `database`, keeping the rows of `readModels`. */
  def apply[F[_]](readModels: List[Backend.ReadModel], database: MemoryDatabase[F])(using
      Concurrent[F]
  ): Backend[F] = new MemoryBackend(readModels, database)
