package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.Concurrent
import cats.effect.MonadCancelThrow
import cats.effect.Ref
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
import io.taig.grimm.store.Commits
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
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
)(using F: Concurrent[F])
    extends Backend[F]:
  private val state = database.state

  override def head: F[Position] = state.get.map(_.head)

  override def committedHead: F[Position] = database.lock.lock.surround(head)

  override def transaction[A](body: Backend.Transaction[F] => F[A]): F[A] =
    transact(working => body(MemoryBackend.Transaction(working)))

  override def appending[A](body: Backend.Appending[F] => F[A]): F[A] =
    transact(working => body(MemoryBackend.Appending(working)))

  /** Runs `body` under the store-wide lock on a copy of the state, and at commit applies only the changes it made to
    * the current state, never the copy, so a runner lock taken meanwhile, which doesn't wait for the lock, survives.
    */
  private def transact[A](body: Ref[F, MemoryBackend.Working] => F[A]): F[A] =
    database.lock.lock.surround:
      state.get
        .flatMap(current => Ref.of[F, MemoryBackend.Working](MemoryBackend.Working(current, identity)))
        .flatMap: working =>
          body(working).flatTap(_ => working.get.flatMap(finished => state.update(finished.changes)))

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
                    case (state, (id, rows)) =>
                      state
                        .version(id)(_.folded(rows))
                        // Unless a catch-up moved it past already
                        .registration(id)(registration =>
                          if registration.checkpoint >= last then registration else registration.copy(checkpoint = last)
                        )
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
    state.get.map(_.versions.toList.map((id, version) => Backend.Version(id, version.fingerprint, version.current)))

  override def register(readModel: Backend.ReadModel): F[Unit] =
    database.lock.lock.surround:
      state.update: current =>
        if current.versions.contains(readModel.id) then current
        else
          current.copy(
            versions = current.versions
              .updated(readModel.id, MemoryDatabase.Version(readModel.fingerprint, current = false, Map.empty)),
            registry = current.registry
              .updated(RunnerId.ReadModel(readModel.id), Backend.Registration(Position.start, failure = None))
          )

  override def catchUp(
      readModel: Backend.ReadModel,
      from: Position,
      upTo: Position,
      maxBatch: Int
  ): F[Option[Position]] =
    database.lock.lock.surround:
      state.get.flatMap: current =>
        current.registry
          .get(RunnerId.ReadModel(readModel.id))
          .liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered"))
          .flatMap: registration =>
            Commits.refusal(upTo, maxBatch, current.head) match
              case Some(refusal)                           => F.raiseError(refusal)
              case None if registration.checkpoint != from => F.pure(None)
              case None                                    =>
                val events = current.events
                  .filter(event => event.position > from && event.position <= upTo && readModel.handled(event))
                  .take(maxBatch)
                val reached = Commits.reached(events, maxBatch, upTo)
                // One batch, revealed with the keys as they are now
                reveal(Chunk.from(events)).flatMap: revealed =>
                  val routed = current.rows(readModel.id, revealed.toList.flatMap(readModel.routes))
                  readModel
                    .fold(routed, revealed.toList)
                    .liftTo[F]
                    .flatMap: rows =>
                      state.set(
                        current
                          .version(readModel.id)(_.folded(rows))
                          .registration(readModel.id)(_ => Backend.Registration(reached, failure = None))
                      )
                    .as(Some(reached))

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

  override def registry: F[Map[RunnerId, Backend.Registration]] = state.get.map(_.registry)

  override def swap(id: RunnerId, from: Option[Position], next: Option[Backend.Registration]): F[Boolean] =
    Backend.unswappable(id, from, next) match
      case Some(refused) => F.raiseError(refused)
      case None          =>
        database.lock.lock.surround:
          state.modify: current =>
            if current.registry.get(id).map(_.checkpoint) != from then (current, false)
            else (current.copy(registry = current.registry.updatedWith(id)(_ => next)), true)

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
        val dropped = (id: ReadModel.Id) => id.name == readModel.id.name && id != readModel.id
        current
          .copy(
            versions = current.versions.filterNot((id, _) => dropped(id)),
            registry = current.registry.filterNot:
              case (RunnerId.ReadModel(id), _) => dropped(id)
              case _                           => false
          )
          .version(readModel.id)(_.copy(current = true))

object MemoryBackend:
  /** What a transaction sees, its own copy of the state with its changes applied, and the `changes` themselves, which
    * its commit applies to the current state.
    */
  final private case class Working(state: MemoryDatabase.State, changes: MemoryDatabase.State => MemoryDatabase.State):
    /** This with `change` applied to the copy, and among the changes to commit. */
    def changed(change: MemoryDatabase.State => MemoryDatabase.State): Working =
      Working(change(state), changes.andThen(change))

  /** A transaction on the copy in `working`, which can't insert events. */
  private class Transaction[F[_]](working: Ref[F, Working])(using MonadCancelThrow[F]) extends Backend.Transaction[F]:
    /** The result `decide` reaches on the copy, and its change, which applies to the copy and is committed. */
    protected def change[A](
        decide: MemoryDatabase.State => Either[Throwable, (A, MemoryDatabase.State => MemoryDatabase.State)]
    ): F[A] =
      working
        .modify: current =>
          decide(current.state) match
            case Right((result, change)) => (current.changed(change), Right(result))
            case Left(throwable)         => (current, Left(throwable))
        .rethrow

    private def read[A](query: MemoryDatabase.State => A): F[A] = working.get.map(current => query(current.state))

    override def head: F[Position] = read(_.head)

    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]): F[List[StoredEvent]] =
      read: state =>
        val selected = state.events.filter: event =>
          event.position > after && event.position <= upTo && query.matches(event.eventType, event.tags)
        limit.fold(selected)(selected.take).toList

    override def rows(readModel: Backend.ReadModel, keys: List[List[String]]): F[List[Backend.Row]] =
      read(_.rows(readModel.id, keys))

    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean): F[Unit] =
      change: state =>
        val stored = state.rows(readModel.id, rows.map(_.row.key)).map(row => row.key -> row.position).toMap
        // The fold-once rule: a row is only written over one whose position is below its own
        val written = rows.filter(folded => overwrite || stored.get(folded.row.key).forall(_ < folded.row.position))
        Right(((), _.version(readModel.id)(_.folded(written))))

    override def advance(readModel: Backend.ReadModel, to: Position): F[Unit] =
      change: _ =>
        Right(
          (
            (),
            _.registration(readModel.id)(registration =>
              if registration.checkpoint >= to then registration else registration.copy(checkpoint = to)
            )
          )
        )

    override def move(readModel: Backend.ReadModel, from: Position, to: Position): F[Boolean] =
      change: state =>
        if !state.registry.get(RunnerId.ReadModel(readModel.id)).exists(_.checkpoint == from) then
          Right((false, identity))
        else Right((true, _.registration(readModel.id)(_ => Backend.Registration(to, failure = None))))

  /** A transaction on the copy in `working` that holds the store-wide lock, so it can insert events. Every insert
    * leaves a gap before its first position, as a rolled back Postgres transaction does.
    */
  final private class Appending[F[_]](working: Ref[F, Working])(using MonadCancelThrow[F])
      extends Transaction[F](working)
      with Backend.Appending[F]:
    override def insert(
        events: NonEmptyList[NewEvent],
        condition: Option[AppendCondition]
    ): F[Either[Backend.Conflict, NonEmptyList[StoredEvent]]] =
      change: state =>
        Defect.DuplicateId.among(events.map(_.id), state.ids.contains) match
          case Some(duplicate) => Left(duplicate)
          case None            =>
            if condition.exists(condition => state.events.exists(condition.selects)) then
              Right((Left(Backend.Conflict), identity))
            else
              val inserted =
                events.zipWithIndex.map((event, index) => event.at(Position(state.head.value + index + 2)))
              Right(
                (
                  Right(inserted),
                  current =>
                    current.copy(
                      events = current.events ++ inserted.toList,
                      ids = current.ids ++ inserted.map(_.id).toList
                    )
                )
              )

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
      Concurrent[F]
  ): Backend[F] = new MemoryBackend(readModels, reveal, database)
