package io.taig.grimm.store.memory

import cats.data.Chain
import cats.data.NonEmptyList
import cats.effect.Concurrent
import cats.effect.MonadCancelThrow
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import io.circe.Json
import io.taig.grimm.CodePoints
import io.taig.grimm.Comparison
import io.taig.grimm.DateTime
import io.taig.grimm.Lookup
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.Sphere
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Backlog
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.StoredEvent
import io.taig.grimm.store.Tagging
import io.taig.grimm.store.TenureNumber

import java.time.Instant
import java.util.UUID

/** The backend that keeps its events and read model versions in a [[MemoryDatabase]], as the same JSON a Postgres
  * backend stores, under the same guarantees: positions in commit order, conditions checked under the store-wide lock,
  * unique ids, and transactions that commit everything they did, or nothing.
  *
  * Every kind of transaction takes the store-wide lock, the database's mutex, and works on its own copy of the state,
  * so a transaction that fails leaves nothing behind, and two moves of one checkpoint take turns. Every insert leaves a
  * gap before its first position, as a rolled back Postgres transaction does, so code that counts positions instead of
  * comparing them fails here too.
  */
final class MemoryBackend[F[_]] private (
    readModels: List[Backend.ReadModel],
    database: MemoryDatabase[F]
)(using F: Concurrent[F])
    extends Backend[F]:
  private val state = database.state

  override val head: F[Position] = state.get.map(_.head)

  override def transaction[A](body: Backend.Transaction[F] => F[A]): F[A] =
    transact(working => body(MemoryBackend.Transaction(working)))

  override def appending[A](body: Backend.Appending[F] => F[A]): F[A] =
    transact(working => body(MemoryBackend.Appending(working)))

  override val idle: F[Unit] = database.lock.lock.surround(F.unit)

  override def takingOver[A](body: Backend.TakingOver[F] => F[A]): F[A] =
    transact(working => body(MemoryBackend.TakingOver(working)))

  /** A node is gone from the database's nodes once it is released. */
  override def node(id: UUID, version: Fingerprint): Resource[F, Backend.Node[F]] =
    Resource
      .make(database.nodes.update(_.including(id)))(_ => database.nodes.update(_.without(id)))
      .as(MemoryBackend.Node(id, version, database))

  override def occupied(tenure: TenureNumber): F[Boolean] = database.nodes.get.map(_.occupied(tenure))

  override def vacated(tenure: TenureNumber): F[Unit] = database.nodes.waitUntil(!_.occupied(tenure))

  /** It never changes: a database in memory is gone before another release of Grimm could open it. */
  override val format: Int = 1

  override val outdated: F[Boolean] = F.pure(false)

  override val tenure: F[Option[Backend.Tenure]] = transaction(_.tenure)

  /** Runs `body` under the store-wide lock on a copy of the state, and at commit applies only the changes it made to
    * the current state, never the copy.
    */
  private def transact[A](body: Ref[F, MemoryBackend.Working] => F[A]): F[A] =
    database.lock.lock.surround:
      state.get
        .flatMap(current => Ref.of[F, MemoryBackend.Working](MemoryBackend.Working(current, Chain.empty)))
        .flatMap: working =>
          body(working).flatTap(_ => working.get.flatMap(finished => state.update(finished.commit)))

  override def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent] =
    Stream
      .eval(state.get)
      .flatMap(state => Stream.emits(state.events(query, after, upTo)))

  override def rows(id: ReadModel.Id, keys: List[List[String]]): F[List[Backend.Row]] =
    state.get.map(_.rows(id, keys))

  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[Json]],
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[Backend.Row]] =
    F.fromEither(Backend.declared(readModels, id, lookup))
      .flatMap: (_, lookup) =>
        state.get.map: current =>
          val rows = MemoryBackend.ordered(current, id, lookup, arguments, after)
          limit.fold(rows)(rows.take)

  override def startable(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[Json]],
      runner: RunnerId,
      at: Instant,
      limit: Int
  ): F[List[Backend.Startable]] =
    F.fromEither(Backend.declared(readModels, id, lookup))
      .flatMap: (_, lookup) =>
        state.get.map: current =>
          val entries = current.entries.getOrElse(runner, Map.empty)
          MemoryBackend
            .ordered(current, id, lookup, arguments, after = None)
            .map(row => Backend.Startable(row, entries.get(Backend.Entry.Key.Row(row.key))))
            .filter(found =>
              found.entry.forall(entry => !entry.due.isAfter(at) || entry.taken.position != found.row.position)
            )
            .take(limit)

  override def keys(id: ReadModel.Id, lookup: String, arguments: List[Option[Json]]): F[List[List[String]]] =
    this.lookup(id, lookup, arguments, after = None, limit = None).map(_.map(_.key))

  override def count(id: ReadModel.Id, lookup: String, arguments: List[List[Option[Json]]]): F[List[Long]] =
    F.fromEither(Backend.declared(readModels, id, lookup))
      .flatMap: (_, lookup) =>
        state.get.map(current => arguments.map(MemoryBackend.matching(current, id, lookup, _).size.toLong))

  override def countPer(id: ReadModel.Id, lookup: String, arguments: List[Option[Json]]): F[List[Backend.Counted]] =
    F.fromEither(Backend.counting(readModels, id, lookup))
      .flatMap: (_, lookup, counting) =>
        state.get.map: current =>
          MemoryBackend
            .matching(current, id, lookup, arguments)
            .flatMap: row =>
              val elements = row.columns.get(counting.per).flatMap(_.asArray).orEmpty.toList
              val highest = counting.highest.flatMap(row.columns.get)
              elements.groupBy(identity).values.map(MemoryBackend.first(_) -> highest)
            .groupMap((element, _) => element)(identity)
            .values
            .map: holding =>
              Backend.Counted(
                MemoryBackend.first(holding.map((element, _) => element)),
                holding.size.toLong,
                holding.flatMap((_, highest) => highest).maxOption(using Comparison.values)
              )
            .toList

  override def backlog(id: ReadModel.Id, lookup: String, arguments: List[Option[Json]]): F[Backlog] =
    F.fromEither(Backend.timed(readModels, id, lookup))
      .flatMap: (_, lookup, timed) =>
        state.get.flatMap: current =>
          val rows = MemoryBackend.matching(current, id, lookup, arguments.updated(timed, None))
          F.fromEither(MemoryBackend.backlog(rows, lookup, arguments, timed))

  override def workload(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Option[Json]],
      runner: RunnerId,
      attempts: Int,
      at: Instant,
      limit: Int
  ): F[Backend.Workload] =
    F.fromEither(Backend.timed(readModels, id, lookup))
      .flatMap: (_, lookup, timed) =>
        state.get.flatMap: current =>
          val rows = MemoryBackend.matching(current, id, lookup, arguments.updated(timed, None))
          val entries = current.entries.getOrElse(runner, Map.empty)
          val entered = rows.map: folded =>
            folded -> entries
              .get(Backend.Entry.Key.Row(folded.row.key))
              .filter(_.taken.position == folded.row.position)
          val open = entered.collect:
            case (row, entry) if entry.forall(entry => entry.start.isEmpty && !entry.due.isAfter(at)) => row
          val (exhausted, others) = entered.flatMap(_._2).partition(_.exhausted(attempts))
          F.fromEither(MemoryBackend.backlog(open, lookup, arguments, timed))
            .map: backlog =>
              Backend.Workload(
                backlog,
                attempts = MemoryBackend.attempts(others, limit),
                givingUp = MemoryBackend.attempts(exhausted, limit)
              )

  override val versions: F[List[Backend.Version]] = state.get.map(_.stored)

  override val registry: F[Map[RunnerId, Backend.Registration]] = state.get.map(_.registry)

  override def entries(runner: RunnerId, limit: Option[Int]): F[List[Backend.Entry]] =
    state.get.map(_.entries(runner, limit))

  override def attempts(runner: RunnerId, limit: Int): F[Backend.Attempts] =
    state.get.map(current => MemoryBackend.attempts(current.entries(runner, limit = None), limit))

  override val eventTypes: F[List[Backend.EventType]] = state.get.map(_.eventTypes)

  override val runnerLockHolder: F[Option[UUID]] =
    (state.get, database.nodes.get).mapN((state, nodes) => state.tenure.flatMap(held => nodes.runners.get(held.number)))

object MemoryBackend:
  /** The node `id` of the application version `version` among all that have the `database` open. */
  final private class Node[F[_]](
      override val id: UUID,
      version: Fingerprint,
      database: MemoryDatabase[F]
  )(using F: Concurrent[F])
      extends Backend.Node[F]:
    private val nodes: SignallingRef[F, MemoryDatabase.Nodes] = database.nodes

    override val takeBuild: F[Backend.Builder] = changing(asking)

    override def awaitBuild(accepted: Backend.Builder => Boolean): F[Backend.Builder] =
      takeBuild.flatMap: builder =>
        if accepted(builder) then F.pure(builder)
        else nodes.waitUntil(nodes => accepted(asking(nodes)._2)) *> awaitBuild(accepted)

    override val endBuild: F[Unit] =
      nodes.update(nodes => nodes.copy(builder = nodes.builder.filterNot((holder, _) => holder == id)))

    /** What becomes of `nodes` once this one asked for the right to build, and who has it then. */
    private def asking(nodes: MemoryDatabase.Nodes): (MemoryDatabase.Nodes, Backend.Builder) = nodes.builder match
      case None                              => (nodes.copy(builder = Some(id -> version)), Backend.Builder.Self)
      case Some((holder, _)) if holder == id => (nodes, Backend.Builder.Self)
      case Some((_, building)) if building == version => (nodes, Backend.Builder.Sibling)
      case Some(_)                                    => (nodes, Backend.Builder.Other)

    override def occupy(tenure: TenureNumber): F[Unit] =
      changing(nodes => (nodes.copy(tenures = nodes.tenures.updated(id, tenure)), ()))

    /** A node that is gone was taken from `nodes`, and the lock with it. Another one may hold it by the time that this
      * one gives it up.
      */
    override def runnerLock(tenure: TenureNumber): Resource[F, Option[Backend.RunnerLock[F]]] =
      val taking = changing: nodes =>
        if nodes.runners.contains(tenure) then (nodes, false)
        else (nodes.copy(runners = nodes.runners.updated(tenure, id)), true)
      val givingUp = nodes.update: nodes =>
        if nodes.runners.get(tenure).contains(id) then nodes.copy(runners = nodes.runners.removed(tenure)) else nodes
      val lost = nodes.waitUntil(!_.runners.get(tenure).contains(id))
      Resource.make(taking)(givingUp.whenA(_)).map(Option.when(_)(Backend.RunnerLock(lost)))

    /** The head says it, which an append alone moves, and it is there from the start. */
    override val appended: Stream[F, Unit] =
      Stream.exec(changing((_, ()))) ++ database.state.discrete
        .map(_.head)
        .changes
        .void
        .interruptWhen(nodes.waitUntil(!_.open.contains(id)).attempt)

    /** Changes `nodes` by `change`, unless this node is gone: it can't hold anything anymore then. */
    private def changing[A](change: MemoryDatabase.Nodes => (MemoryDatabase.Nodes, A)): F[A] =
      nodes
        .modify: nodes =>
          if nodes.open.contains(id) then change(nodes).map(Right(_))
          else (nodes, Left(IllegalStateException("The node is closed")))
        .rethrow

  /** What a transaction sees, its own copy of the state with its changes applied, and the `changes` themselves, in the
    * order it made them. They are kept apart, never composed into one function: an import makes one per batch, and that
    * many nested calls don't fit the stack.
    */
  final private case class Working(
      state: MemoryDatabase.State,
      changes: Chain[MemoryDatabase.State => MemoryDatabase.State]
  ):
    /** This with `change` applied to the copy, and among the changes to commit. */
    def changed(change: MemoryDatabase.State => MemoryDatabase.State): Working =
      Working(change(state), changes.append(change))

    /** The `current` state with every change made to it, as the transaction commits. */
    def commit(current: MemoryDatabase.State): MemoryDatabase.State =
      changes.foldLeft(current)((state, change) => change(state))

  /** What a transaction decided on its copy: the `result` it returns, and the `change` it makes, which applies to the
    * copy and is committed.
    */
  final private case class Decision[+A](result: A, change: MemoryDatabase.State => MemoryDatabase.State)

  private object Decision:
    /** A decision that returns `result` and changes nothing. */
    def unchanged[A](result: A): Decision[A] = Decision(result, identity)

    /** A decision that makes `change` and returns nothing. */
    def changing(change: MemoryDatabase.State => MemoryDatabase.State): Decision[Unit] = Decision((), change)

  /** A transaction on the copy in `working`, which can't insert events. */
  private class Transaction[F[_]](working: Ref[F, Working])(using F: MonadCancelThrow[F])
      extends Backend.Transaction[F]:
    /** Returns the result of what `decision` decides on the copy and makes its change, or fails with what it fails
      * with, leaving the copy as it is.
      */
    protected def decide[A](decision: MemoryDatabase.State => Either[Throwable, Decision[A]]): F[A] =
      working
        .modify: current =>
          decision(current.state) match
            case Right(decided)  => (current.changed(decided.change), Right(decided.result))
            case Left(throwable) => (current, Left(throwable))
        .rethrow

    /** What `inspection` finds on the copy, changing nothing. */
    protected def inspect[A](inspection: MemoryDatabase.State => A): F[A] =
      working.get.map(current => inspection(current.state))

    override val tenure: F[Option[Backend.Tenure]] = inspect(_.tenure)

    override val head: F[Position] = inspect(_.head)

    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]): F[List[StoredEvent]] =
      inspect: state =>
        val selected = state.events(query, after, upTo)
        limit.fold(selected)(selected.take).toList

    override def rows(
        selections: NonEmptyList[(Backend.ReadModel, List[List[String]])]
    ): F[Map[ReadModel.Id, List[Backend.Row]]] =
      inspect: state =>
        selections.toList
          .map((readModel, keys) => readModel.id -> state.rows(readModel.id, keys))
          .filter((_, rows) => rows.nonEmpty)
          .toMap

    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean): F[Unit] =
      decide(state => Right(Decision.changing(writing(state, readModel, rows, overwrite))))

    override def advance(folded: NonEmptyList[(Backend.ReadModel, List[Backend.Folded])], to: Position): F[Unit] =
      decide: state =>
        val changes = folded.map: (readModel, rows) =>
          writing(state, readModel, rows, overwrite = false).andThen(_.registration(readModel.id): registration =>
            if registration.checkpoint >= to then registration else registration.copy(checkpoint = to))
        Right(Decision.changing(changes.reduceLeft(_ andThen _)))

    /** The change that writes `rows` of `readModel` over those that `state` holds: unless they `overwrite` them, only
      * over one whose position is below its own, the fold-once rule.
      */
    private def writing(
        state: MemoryDatabase.State,
        readModel: Backend.ReadModel,
        rows: List[Backend.Folded],
        overwrite: Boolean
    ): MemoryDatabase.State => MemoryDatabase.State =
      val stored = state.rows(readModel.id, rows.map(_.row.key)).map(row => row.key -> row.position).toMap
      val written = rows.filter(folded => overwrite || stored.get(folded.row.key).forall(_ < folded.row.position))
      _.version(readModel.id)(_.folded(written))

    override def move(readModel: Backend.ReadModel, from: Position, to: Position): F[Boolean] =
      decide: state =>
        if !state.registry.get(RunnerId.ReadModel(readModel.id)).exists(_.checkpoint == from) then
          Right(Decision.unchanged(false))
        else Right(Decision(true, _.registration(readModel.id)(_ => Backend.Registration(to, failure = None))))

    override def record(taggings: Map[String, Tagging]): F[Unit] =
      decide(_ => Right(Decision.changing(current => current.copy(taggings = current.taggings ++ taggings))))

    override def register(readModel: Backend.ReadModel): F[Unit] =
      decide: state =>
        if state.versions.contains(readModel.id) then Right(Decision.unchanged(()))
        else
          Right:
            Decision.changing: current =>
              current.copy(
                versions = current.versions
                  .updated(
                    readModel.id,
                    MemoryDatabase.Version(readModel.fingerprint, current = false, maintained = false, Map.empty)
                  ),
                registry = current.registry
                  .updated(RunnerId.ReadModel(readModel.id), Backend.Registration(Position.start, failure = None))
              )

    override def swap(
        id: RunnerId,
        from: Option[Backend.Registration],
        next: Option[Backend.Registration]
    ): F[Boolean] =
      decide: state =>
        Backend.unswappable(id, from, next) match
          case Some(refused)                          => Left(refused)
          case None if state.registry.get(id) != from => Right(Decision.unchanged(false))
          case None                                   =>
            Right(Decision(true, current => current.copy(registry = current.registry.updatedWith(id)(_ => next))))

    override def writeEntry(runner: RunnerId, entry: Backend.Entry): F[Boolean] =
      decide: state =>
        Right:
          if state.entries.get(runner).exists(_.contains(entry.key)) then Decision.unchanged(false)
          else Decision(true, _.entered(runner)(_.updated(entry.key, entry)))

    override def swapEntry(runner: RunnerId, from: Backend.Entry, next: Option[Backend.Entry]): F[Boolean] =
      decide: state =>
        Right:
          if state.entries.get(runner).flatMap(_.get(from.key)).contains(from) then
            Decision(true, _.entered(runner)(_.updatedWith(from.key)(_ => next)))
          else Decision.unchanged(false)

    override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken): F[Boolean] =
      val key = Backend.Entry.Key.of(taken)
      decide: state =>
        Right:
          if state.entries.get(runner).flatMap(_.get(key)).exists(_.taken == taken) then
            Decision(true, _.entered(runner)(_.removed(key)))
          else Decision.unchanged(false)

    override def deleteEntries(runner: RunnerId): F[Unit] =
      decide(_ => Right(Decision.changing(_.entered(runner)(_ => Map.empty))))

    /** Nothing to do: a lookup scans the rows. */
    override def index(readModel: Backend.ReadModel): F[Unit] = F.unit

    override def discard(id: ReadModel.Id): F[Unit] =
      decide: state =>
        val unfinished = state.versions.get(id).exists(!_.current)
        Right(if unfinished then Decision.changing(_.dropped(_ == id)) else Decision.unchanged(()))

  /** A transaction on the copy in `working` that holds the store-wide lock, so it can insert events. Every insert
    * leaves a gap before its first position, as a rolled back Postgres transaction does.
    */
  final private class Appending[F[_]](working: Ref[F, Working])(using MonadCancelThrow[F])
      extends Transaction[F](working)
      with Backend.Appending[F]:
    /** Whatever changes the registry takes the store-wide lock, which this transaction holds. */
    override val registry: F[Map[RunnerId, Backend.Registration]] = inspect(_.registry)

    override def insert(
        events: NonEmptyList[NewEvent],
        condition: Option[AppendCondition]
    ): F[Either[Backend.Conflict, NonEmptyList[StoredEvent]]] =
      decide: state =>
        Defect.DuplicateId.among(events.map(_.id), state.ids.contains) match
          case Some(duplicate) => Left(duplicate)
          case None            =>
            if condition.exists(condition => state.events.exists(condition.selects)) then
              Right(Decision.unchanged(Left(Backend.Conflict)))
            else
              val inserted =
                events.zipWithIndex.map((event, index) => event.at(Position(state.head.value + index + 2)))
              Right(
                Decision(
                  Right(inserted),
                  current =>
                    current.copy(
                      events = current.events ++ inserted.toList,
                      ids = current.ids ++ inserted.map(_.id).toList
                    )
                )
              )

  /** The rows of the read model `id` that `lookup` matches with `arguments` and that come past `after`, in its order.
    */
  private def ordered(
      state: MemoryDatabase.State,
      id: ReadModel.Id,
      lookup: Backend.Lookup,
      arguments: List[Option[Json]],
      after: Option[Backend.After]
  ): List[Backend.Row] =
    val order = this.order(lookup.orderings)
    // What a row, or the one a page ended at, is ordered by, given its value in each ordering
    def by(values: List[Option[Json]]): List[Option[Json]] =
      lookup.orderings
        .zip(values)
        .map((ordering, value) => value.map(orderedBy(lookup, ordering, arguments)))
    matching(state, id, lookup, arguments)
      .map(row => (by(lookup.orderings.map(ordering => row.columns.get(ordering.column))), row.row))
      .filter((values, row) => after.forall(after => order.gt((values, row.key), (by(after.orderings), after.key))))
      .sortBy((values, row) => (values, row.key))(using order)
      .map(_._2)

  /** The rows of the read model `id` that `lookup` matches with `arguments`, in no particular order. */
  private def matching(
      state: MemoryDatabase.State,
      id: ReadModel.Id,
      lookup: Backend.Lookup,
      arguments: List[Option[Json]]
  ): List[Backend.Folded] =
    state.versions.get(id).toList.flatMap(_.rows.values).filter(matches(lookup, arguments))

  /** A transaction on the copy in `working` that can begin a tenure. */
  final private class TakingOver[F[_]](working: Ref[F, Working])(using F: MonadCancelThrow[F])
      extends Transaction[F](working)
      with Backend.TakingOver[F]:
    override val migrate: F[Unit] = F.unit

    override val versions: F[List[Backend.Version]] = inspect(_.stored)

    override val eventTypes: F[List[Backend.EventType]] = inspect(_.eventTypes)

    override val registry: F[Map[RunnerId, Backend.Registration]] = inspect(_.registry)

    override def replace(readModel: Backend.ReadModel): F[Unit] =
      decide: _ =>
        Right:
          Decision.changing:
            _.dropped(id => id.name == readModel.id.name && id != readModel.id)
              .version(readModel.id)(_.copy(current = true))

    override def maintain(readModels: List[Backend.ReadModel]): F[Unit] =
      val maintained = readModels.map(_.id).toSet
      decide: _ =>
        Right:
          Decision.changing: current =>
            current.copy(versions = current.versions.map: (id, version) =>
              id -> version.copy(maintained = version.current && maintained(id)))

    override def begin(version: Fingerprint): F[Backend.Tenure] =
      decide: state =>
        val tenure = Backend.Tenure(state.tenure.fold(TenureNumber.first)(_.number.next), version)
        Right(Decision(tenure, _.copy(tenure = Some(tenure))))

  /** What `entries` say of a runner's attempts, naming at most `limit` of those that failed and wait. */
  private def attempts(entries: List[Backend.Entry], limit: Int): Backend.Attempts =
    val (waiting, rest) = entries.partition(_.waits)
    val most = waiting.sortBy(entry => (entry.failure.fold(0)(-_.times), entry.due)).take(limit)
    Backend.Attempts.of(rest ++ most, waiting = waiting.size)

  /** What `rows`, which `lookup` finds with `arguments` at some time, leave to do at the one that is the argument with
    * the index `timed`.
    */
  private def backlog(
      rows: List[Backend.Folded],
      lookup: Backend.Lookup,
      arguments: List[Option[Json]],
      timed: Int
  ): Either[Throwable, Backlog] =
    def first(rows: List[Backend.Folded]): Either[Throwable, Option[Backlog.Rows]] = rows
      .flatMap(_.columns.get(lookup.filters(timed).column))
      .minOption(using Comparison.values)
      .flatMap(_.asString)
      .traverse(DateTime.parse(_).leftMap(IllegalStateException(_)))
      .map(_.map(Backlog.Rows(rows.size.toLong, _)))
    val (due, later) = rows.partition(matches(lookup, arguments))
    (first(due), first(later)).mapN(Backlog(_, _))

  /** Whether `lookup` finds `row` with `arguments`. */
  private def matches(lookup: Backend.Lookup, arguments: List[Option[Json]])(row: Backend.Folded): Boolean =
    Comparison.matches(lookup.filters.map(filter => (filter.kind, filter.column)), arguments)(row.columns)

  /** The one of `elements`, which are equal, that comes first as text, code point by code point. They differ in the
    * zeros at the end of their numbers' decimals alone.
    */
  private def first(elements: List[Json]): Json = elements.minBy(_.noSpaces)(using CodePoints)

  /** What `ordering` orders rows of `lookup` by, given the `value` of its column: the value itself, or, for a nearness
    * ordering, the chord between the point and its argument's center.
    */
  private def orderedBy(lookup: Backend.Lookup, ordering: Backend.Part, arguments: List[Option[Json]])(
      value: Json
  ): Json =
    lookup
      .measuredFrom(ordering)
      .flatMap(arguments.lift)
      .flatten
      .flatMap(Comparison.center)
      .fold(value): center =>
        Sphere.Vector.read(value).map(point => Json.fromDoubleOrNull(Sphere.chord(point, center))).getOrElse(Json.Null)

  /** The order of rows by their value in each of `orderings`, one after another, those without one last in it, then by
    * their keys in the direction of the last ordering. Without an ordering, by their keys.
    */
  private def order(orderings: List[Backend.Part]): Ordering[(List[Option[Json]], List[String])] =
    val directions = orderings.map(ordering => if ordering.kind == Lookup.Kind.Descending then -1 else 1)
    val ofKeys = directions.lastOption.getOrElse(1)
    (left, right) =>
      directions.iterator
        .zip(left._1.iterator.zip(right._1))
        .map:
          case (direction, (Some(left), Some(right))) => direction * Comparison.values.compare(left, right)
          case (_, (Some(_), None))                   => -1
          case (_, (None, Some(_)))                   => 1
          case (_, (None, None))                      => 0
        .find(_ != 0)
        .getOrElse(ofKeys * Backend.keys.compare(left._2, right._2))

  /** A backend over `database`, keeping the rows of `readModels`. */
  def apply[F[_]](readModels: List[Backend.ReadModel], database: MemoryDatabase[F])(using
      Concurrent[F]
  ): Backend[F] = new MemoryBackend(readModels, database)
