package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.MonadCancelThrow
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.taig.grimm.Lookup
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Sphere
import io.taig.grimm.store.StoredEvent

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** The backend that keeps its events and read model versions in a [[MemoryDatabase]], as the same JSON a Postgres
  * backend stores, under the same guarantees: one store-wide lock per append, positions in commit order, conditions
  * checked under the lock, unique ids, and inline read models folded in the same commit as the append, or not at all.
  *
  * Every append leaves a gap before its first position, as a rolled back Postgres transaction does, so code that counts
  * positions instead of comparing them fails here too. Every change to the database takes the lock, so a catch-up is
  * never lost to an append that read the database before it.
  */
final class MemoryBackend[F[_]] private (
    readModels: List[Backend.ReadModel],
    reveal: Backend.Reveal[F],
    database: MemoryDatabase[F]
)(using F: MonadCancelThrow[F])
    extends Backend[F]:
  private val state = database.state

  override def head: F[Position] = state.get.map(_.head)

  override def committedHead: F[Position] = database.lock.lock.surround(head)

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
              val folding = readModels.filter(readModel => readModel.inline && appended.exists(readModel.handled))
              // Only what an inline read model folds is revealed, so an append that folds nothing reads no key
              (if folding.isEmpty then F.pure(Chunk.empty) else reveal(Chunk.from(appended.toList)))
                .flatMap: revealed =>
                  // Every fold succeeds before anything is set, so a failing one leaves the store as it was
                  folding
                    .traverse: readModel =>
                      val routed = current.rows(readModel.id, revealed.toList.flatMap(readModel.routes))
                      readModel.fold(routed, revealed.toList).tupleLeft(readModel.id)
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
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[Backend.Row]] =
    readModels
      .find(_.id == id)
      .flatMap(_.lookup(lookup))
      .liftTo[F](IllegalStateException(s"The read model ${id.show} has no lookup $lookup"))
      .flatMap: lookup =>
        state.get.map: current =>
          val order = MemoryBackend.order(lookup.ordering)
          val orderedBy = MemoryBackend.orderedBy(lookup, arguments)
          val rows = current.versions
            .get(id)
            .toList
            .flatMap(_.rows.values)
            .filter(MemoryBackend.matches(lookup, arguments))
            .map(row => (lookup.ordering.flatMap(ordering => row.columns.get(ordering.column)).map(orderedBy), row.row))
            .filter((ordering, row) =>
              after.forall(after => order.gt((ordering, row.key), (after.ordering.map(orderedBy), after.key)))
            )
            .sortBy((ordering, row) => (ordering, row.key))(using order)
            .map(_._2)
          limit.fold(rows)(rows.take)

  override def versions: F[List[Backend.Version]] =
    state.get.map(_.versions.toList.map: (id, version) =>
      Backend.Version(id, version.fingerprint, version.checkpoint, version.current, version.failure))

  override def register(readModel: Backend.ReadModel): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        if current.versions.contains(readModel.id) then current
        else
          val version =
            MemoryDatabase.Version(readModel.fingerprint, Position.start, current = false, Map.empty, failure = None)
          current.copy(versions = current.versions.updated(readModel.id, version))

  override def checkpoint(id: ReadModel.Id): F[Option[Position]] = state.get.map(_.versions.get(id).map(_.checkpoint))

  override def catchUp(
      readModel: Backend.ReadModel,
      from: Position,
      upTo: Position,
      maxBatch: Int
  ): F[Option[Position]] =
    database.lock.lock.surround:
      state.get.flatMap: current =>
        current.versions
          .get(readModel.id)
          .liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered"))
          .flatMap: version =>
            Backend.refusal(upTo, maxBatch, current.head) match
              case Some(refusal)                      => F.raiseError(refusal)
              case None if version.checkpoint != from => F.pure(None)
              case None                               =>
                val events = current.events
                  .filter(event => event.position > from && event.position <= upTo && readModel.handled(event))
                  .take(maxBatch)
                val reached = Backend.reached(events, maxBatch, upTo)
                // One batch, revealed with the keys as they are now
                reveal(Chunk.from(events)).flatMap: revealed =>
                  val routed = current.rows(readModel.id, revealed.toList.flatMap(readModel.routes))
                  readModel
                    .fold(routed, revealed.toList)
                    .liftTo[F]
                    .flatMap: rows =>
                      state.set(current.version(readModel.id)(_.folded(rows, reached).copy(failure = None)))
                    .as(Some(reached))

  override def fail(id: ReadModel.Id, failure: Backend.Failure): F[Unit] =
    database.lock.lock.surround(state.update(_.version(id)(_.copy(failure = Some(failure)))))

  override def recover(id: ReadModel.Id): F[Unit] =
    database.lock.lock.surround(state.update(_.version(id)(_.copy(failure = None))))

  /** Folds the rows from a snapshot of the database, without the lock, then takes it to fold the events appended since
    * and write the rows.
    */
  override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]): F[Unit] =
    val within = keys.toList.toSet
    // Only the events that fold into the rows rebuilt are revealed
    def revealed(events: Vector[StoredEvent]) =
      reveal(Chunk.from(events.filter(readModel.routes(_).exists(within.contains)))).map(_.toList)
    state.get.flatMap: snapshot =>
      revealed(snapshot.events)
        .flatMap(readModel.fold(Nil, _, within).liftTo[F])
        .flatMap: built =>
          database.lock.lock.surround:
            state.get.flatMap: current =>
              revealed(current.events.filter(_.position > snapshot.head))
                .flatMap(readModel.fold(built.map(_.row), _, within).liftTo[F])
                .flatMap: folded =>
                  val rows = (built ++ folded).map(row => row.row.key -> row)
                  state.set(current.version(readModel.id)(version => version.copy(rows = version.rows ++ rows)))

  override def erasure: F[Option[Backend.Erasure]] = state.get.map(_.erasure)

  override def registerErasure(types: Set[String]): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        if current.erasure.exists(_.types == types) then current
        else current.copy(erasure = Some(Backend.Erasure(types, Position.start, failure = None)))

  override def advanceErasure(from: Position, to: Position): F[Boolean] =
    database.lock.lock.surround:
      state.modify: current =>
        current.erasure match
          case Some(erasure) if erasure.checkpoint == from =>
            (current.copy(erasure = Some(erasure.copy(checkpoint = to, failure = None))), true)
          case _ => (current, false)

  override def recoverErasure: F[Unit] =
    database.lock.lock.surround(
      state.update(current => current.copy(erasure = current.erasure.map(_.copy(failure = None))))
    )

  override def failErasure(failure: Backend.Failure): F[Unit] =
    database.lock.lock.surround(
      state.update(current => current.copy(erasure = current.erasure.map(_.copy(failure = Some(failure)))))
    )

  override def automations: F[List[Backend.Registration]] = state.get.map(_.automations.values.toList)

  override def registerAutomation(name: String): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        val registration = Backend.Registration(name, current.head, failure = None)
        current.copy(automations = current.automations.updatedWith(name)(_.orElse(Some(registration))))

  override def unregisterAutomation(name: String): F[Unit] =
    database.lock.lock.surround(state.update(current => current.copy(automations = current.automations - name)))

  override def advanceAutomation(name: String, from: Position, to: Position): F[Boolean] =
    database.lock.lock.surround:
      state.modify: current =>
        current.automations.get(name).filter(_.checkpoint == from) match
          case None               => (current, false)
          case Some(registration) =>
            val moved = registration.copy(checkpoint = to, failure = None)
            (current.copy(automations = current.automations.updated(name, moved)), true)

  override def failAutomation(name: String, failure: Backend.Failure): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        current.copy(automations = current.automations.updatedWith(name)(_.map(_.copy(failure = Some(failure)))))

  override def recoverAutomation(name: String): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        current.copy(automations = current.automations.updatedWith(name)(_.map(_.copy(failure = None))))

  override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration): F[Boolean] =
    state.modify: current =>
      val free = current.runnerLock.forall((holder, expires) => holder == node || expires.isBefore(at))
      if free then (current.copy(runnerLock = Some(node -> at.plusNanos(lease.toNanos))), true) else (current, false)

  override def releaseRunnerLock(node: UUID): F[Unit] =
    state.update(current => current.copy(runnerLock = current.runnerLock.filterNot((holder, _) => holder == node)))

  override def runnerLockHolder(at: Instant): F[Option[UUID]] =
    state.get.map(_.runnerLock.collect { case (holder, expires) if !expires.isBefore(at) => holder })

  override def replace(readModel: Backend.ReadModel): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        val kept = current.versions.filter((id, _) => id.name != readModel.id.name || id == readModel.id)
        current.copy(versions = kept).version(readModel.id)(_.copy(current = true))

object MemoryBackend:
  /** Whether `row` holds, in the column of each of `lookup`'s filters, what that filter's kind matches its argument
    * with. A row without a value in a filter's column matches no argument.
    */
  private def matches(lookup: Backend.Lookup, arguments: List[Json])(row: Backend.Folded): Boolean =
    lookup.filters
      .zip(arguments)
      .forall: (filter, argument) =>
        row.columns
          .get(filter.column)
          .exists: value =>
            filter.kind match
              case Lookup.Kind.Equal    => value == argument
              case Lookup.Kind.Range    => within(value, argument)
              case Lookup.Kind.Contains => value.asArray.exists(_.contains(argument))
              case Lookup.Kind.Near     => near(value, argument)
              case Lookup.Kind.Overlaps => overlaps(value, argument)
              // An ordering is never among the filters
              case Lookup.Kind.Ascending | Lookup.Kind.Descending => true

  /** Whether the point `value`, `[x, y, z]`, lies within `circle`, `{"center": [x, y, z], "within": …}`: its chord from
    * the center is at most the greatest one within. The margin only ever narrows down what an index scans.
    */
  private def near(value: Json, circle: Json): Boolean =
    (Sphere.Vector.read(value), center(circle), circle.hcursor.downField("within").focus.flatMap(_.asNumber))
      .mapN((point, center, within) => Sphere.chord(point, center) <= within.toDouble)
      .contains(true)

  /** The center of `circle`, `{"center": [x, y, z], …}`. */
  private def center(circle: Json): Option[Sphere.Vector] =
    circle.hcursor.downField("center").focus.flatMap(Sphere.Vector.read)

  /** Whether the span `value`, `{"start": …, "end": …}`, which starts before it ends, overlaps `bounds`, `{"lower":
    * {"value": …, "inclusive": …} | null, "upper": … | null}`, all canonical date-times: the bounds hold an instant,
    * the span ends after the lower bound and starts before the upper bound, or at it if that is inclusive.
    */
  private def overlaps(value: Json, bounds: Json): Boolean =
    def bound(side: String): Option[(String, Boolean)] =
      val bound = bounds.hcursor.downField(side)
      (
        bound.downField("value").focus.flatMap(_.asString),
        bound.downField("inclusive").focus.flatMap(_.asBoolean)
      ).tupled
    val (lower, upper) = (bound("lower"), bound("upper"))
    val held = (lower, upper) match
      case (Some((lower, inclusive)), Some((upper, upperInclusive))) =>
        lower < upper || (lower == upper && inclusive && upperInclusive)
      case _ => true
    (value.hcursor.get[String]("start").toOption, value.hcursor.get[String]("end").toOption)
      .mapN: (start, end) =>
        held && lower.forall((lower, _) => lower < end) &&
          upper.forall((upper, inclusive) => start < upper || (inclusive && start == upper))
      .contains(true)

  /** What rows of `lookup` are ordered by, given their ordering's column `value`: the value itself, or, for a nearness
    * ordering, the chord between the point and its argument's center.
    */
  private def orderedBy(lookup: Backend.Lookup, arguments: List[Json])(value: Json): Json =
    lookup.measuredFrom
      .flatMap(arguments.lift)
      .flatMap(center)
      .fold(value): center =>
        Sphere.Vector.read(value).map(point => Json.fromDoubleOrNull(Sphere.chord(point, center))).getOrElse(Json.Null)

  /** Whether `value` lies within `bounds`, `{"lower": {"value": …, "inclusive": …} | null, "upper": … | null}`. */
  private def within(value: Json, bounds: Json): Boolean =
    def bound(side: String)(holds: Int => Boolean): Boolean =
      bounds.hcursor
        .downField(side)
        .focus
        .filterNot(_.isNull)
        .forall: bound =>
          val compared = bound.hcursor.downField("value").focus.map(Backend.values.compare(value, _))
          val inclusive = bound.hcursor.downField("inclusive").focus.flatMap(_.asBoolean).contains(true)
          compared.exists(compared => holds(compared) || (inclusive && compared == 0))
    bound("lower")(_ > 0) && bound("upper")(_ < 0)

  /** The order of rows by their value in `ordering`'s column, those without one last, then by their keys in the same
    * direction. Without an ordering, by their keys.
    */
  private def order(ordering: Option[Backend.Part]): Ordering[(Option[Json], List[String])] =
    val direction = if ordering.exists(_.kind == Lookup.Kind.Descending) then -1 else 1
    (left, right) =>
      val byValue = (left._1, right._1) match
        case (Some(left), Some(right)) => direction * Backend.values.compare(left, right)
        case (Some(_), None)           => -1
        case (None, Some(_))           => 1
        case (None, None)              => 0
      if byValue != 0 then byValue else direction * Backend.keys.compare(left._2, right._2)

  /** A backend over `database`, keeping the rows of `readModels`, which folds what `reveal` reveals. */
  def apply[F[_]](readModels: List[Backend.ReadModel], reveal: Backend.Reveal[F], database: MemoryDatabase[F])(using
      MonadCancelThrow[F]
  ): Backend[F] = new MemoryBackend(readModels, reveal, database)
