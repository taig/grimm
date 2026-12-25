package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Async
import cats.effect.Resource
import cats.effect.Sync
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Cursor
import io.taig.grimm.Delivery
import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.grimm.Interpreter
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.NormalForm
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Reaction
import io.taig.grimm.ReadModel
import io.taig.grimm.Recorded
import io.taig.grimm.Rejected
import io.taig.grimm.Several
import io.taig.grimm.Storable
import io.taig.grimm.Supply
import io.taig.grimm.Tag
import io.taig.grimm.Unreactable
import io.taig.otter.JsonCirce
import io.taig.otter.Violations
import io.taig.otter.codec.JsonCirceDecoder
import io.taig.otter.codec.JsonTextDecoder

import java.time.Instant
import java.util.UUID
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.compiletime.constValue
import scala.compiletime.constValueTuple
import scala.compiletime.erasedValue
import scala.compiletime.error
import scala.compiletime.summonFrom
import scala.concurrent.duration.*

/** The typed store of the event model `X` over a [[Backend]]: everything the application does with its events and read
  * models goes through the model's declarations, which encode, decode and derive the tags. There is no raw append or
  * read.
  */
final class Store[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?]] private (
    model: X,
    backend: Backend[F],
    readModels: List[Backend.ReadModel],
    keys: KeyStore[F],
    reveal: Encryption.Reveal[F],
    commits: Commits[F],
    settings: Store.Settings,
    signal: Signal => F[Unit],
    random: SecureRandom[F]
)(using F: Async[F]):
  private val ids: Ids[F] = Ids(random)

  /** The clock's time, truncated to the microsecond, which is as fine as Postgres keeps when an event was recorded. */
  private val now: F[Instant] = DateTime.now[F]

  /** The erasure runner over this store's keys and the read models it keeps. */
  private val erasure: ErasureRunner[F] = ErasureRunner(backend, commits, keys, model.erasing, readModels)

  /** The read models delivered asynchronously, which the runners catch up. */
  private val asynchronous: List[Backend.ReadModel] = readModels.filterNot(_.inline)

  /** The automations that the settings don't switch off, which the runners and [[settle]] run. */
  private val enabled: List[Automation[?, ?, ?, ?, ?, ?, ?, ?, ?]] =
    model.automations.filter(automation => settings.automation(automation.name).enabled)

  /** `events` as every append stores them, sealed under this store's keys. */
  private def seal(events: NonEmptyList[NewEvent]): F[NonEmptyList[NewEvent]] = Store.seal(keys, random)(events)

  /** Executes `command` with `input` and the caller's `metadata`: reads the command's decision model up to the head,
    * decides, guards the event model's constraints at the same head, and appends on the condition that nothing it or
    * the guard read changed since. If something did, it reports a [[Signal.Command.Retried]], then reads and decides
    * again, with the same supplied values, up to [[Store.Settings.retries]] times. The last of these attempts holds the
    * store-wide lock from before it reads until it has appended, so nothing it read can change, and the command is
    * accepted or refused, however many others change the same thing (ADR 0049).
    *
    * Compiles only for a command of this store's event model. Rejections and the rejections of the constraints that
    * guard the command are values; only infrastructure failures and [[Defect]]s are raised in `F`. A store-wide lock
    * that isn't free in time is one, a [[Defect.LockTimeout]], and isn't tried again. So is an event that holds text, a
    * number or a tag no store does, a [[Defect.Unstorable]], an event that its event type, the metadata's schema or the
    * tag type of one of its tags wouldn't read again, a [[Defect.Unreadable]], and a decision model or a constraint
    * read by a tag no store holds, a [[Defect.Untaggable]]. What the command's decision throws fails `F` as it is, and
    * so does an event it returns of another event type than the event set's one of its name, a
    * [[io.taig.grimm.ForeignEvent]]. The envelopes it answers with hold the data and metadata as every read of them
    * does.
    */
  def execute[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[N, I, Rep, S, E, Rej, Sup, M]
  )(using
      Store.Executes[X, Command[N, I, Rep, S, E, Rej, Sup, M]]
  )(input: I, metadata: M): F[Either[Rej | EventModel.Refusals[X, E], Accepted[Rep, M]]] =
    supply(command).flatMap(run(command)(input, _, metadata))

  /** The state of `readModel`'s row for `key`, a value of the tag type its projection is kept by: the projection's
    * initial state if no event was folded into it. An inline read model reflects every command that returned before.
    *
    * Compiles only for a read model of this store's event model. A row that doesn't decode is a [[Defect]], and so is a
    * key that no store holds, a [[Defect.Untaggable]].
    */
  def get[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple](readModel: ReadModel[N, S, K, D, M, L], key: K)(using
      Store.Reads[X, ReadModel[N, S, K, D, M, L]]
  ): F[S] = fetch(readModel, readModel.projection.printed(key))

  /** The state of the one row of `readModel`, whose projection is global. */
  def get[N <: String, S, D <: Delivery, M, L <: AnyNamedTuple](readModel: ReadModel[N, S, Unit, D, M, L])(using
      Store.Reads[X, ReadModel[N, S, Unit, D, M, L]]
  ): F[S] = get(readModel, ())

  /** The state of `readModel`'s row for each of `keys`, as [[get]] answers it for one: the projection's initial state
    * for a key no event was folded into, and one entry for a key given twice. All of them are as of one moment, however
    * many keys there are, so the rows of an inline read model that one command changed are read all changed or all
    * unchanged.
    *
    * Compiles only for a read model of this store's event model. A row that doesn't decode is a [[Defect]], and so is a
    * key that no store holds, a [[Defect.Untaggable]]: either fails the whole read.
    */
  def getAll[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple](
      readModel: ReadModel[N, S, K, D, M, L],
      keys: Iterable[K]
  )(using Store.Reads[X, ReadModel[N, S, K, D, M, L]]): F[Map[K, S]] =
    val entries = keys.toList.fproduct(readModel.projection.printed)
    states(readModel, entries.map(_._2)).map(stateAt => entries.map((key, printed) => key -> stateAt(printed)).toMap)

  /** The rows of `lookup`'s read model that it matches with `arguments`, one per filter: the value itself for one
    * filter, a tuple of them for several, `()` for none. `None` leaves out a filter that is declared
    * [[Lookup.Optional]], so it narrows nothing. A `single` lookup answers with the one row it matches, if any, and two
    * rows are a [[Defect.Ambiguous]]. A `list` answers with every row it matches, in the lookup's order. An inline read
    * model reflects every command that returned before.
    *
    * Compiles only for a lookup of a read model of this store's event model. A row that doesn't decode is a [[Defect]],
    * and so is an argument that no two stores compare alike, a [[Defect.Incomparable]].
    */
  def lookup[N <: String, K, S, A, Q[_]](lookup: Lookup[N, K, S, A, Q])(using
      Store.Looks[X, N, S, K],
      Store.Whole[Q]
  )(arguments: A): F[Q[Lookup.Row[K, S]]] =
    rows(lookup, Columns.arguments(lookup, arguments)).map(Store.Whole[Q].of)

  /** The `page` of rows of `lookup`'s read model that it matches with `arguments`, in the lookup's order, and a cursor
    * at its last row if more rows follow, which the next page starts after. The rows of a cursor's page that changed
    * since are where they are now: a row that moved to before the cursor is skipped, one that moved past it comes
    * again. A page of fewer than one row is a [[Defect.Unpageable]], a cursor that doesn't point into this lookup's
    * rows a [[Defect.ForeignCursor]], and an argument that no two stores compare alike a [[Defect.Incomparable]].
    */
  def lookup[N <: String, K, S, A](lookup: Lookup[N, K, S, A, Paged])(using
      Store.Looks[X, N, S, K]
  )(arguments: A, page: Page): F[Paged[Lookup.Row[K, S]]] =
    this.page(lookup, Columns.arguments(lookup, arguments), page)

  /** How many rows of `lookup`'s read model it matches with `arguments`, which are the ones it is looked up with,
    * whether it answers with one row, every row or pages of them: zero if it matches none. Two rows that a `single`
    * lookup matches are two here, and no defect. An inline read model reflects every command that returned before.
    *
    * It reads no row's state, so a row that wouldn't decode counts as well. It takes longer the more rows match, and is
    * as of a moment of its own, so it may differ from what a lookup before or after it finds.
    *
    * Compiles only for a lookup of a read model of this store's event model. An argument that no two stores compare
    * alike is a [[Defect.Incomparable]].
    */
  def count[N <: String, K, S, A, Q[_]](lookup: Lookup[N, K, S, A, Q])(using
      Store.Looks[X, N, S, K]
  )(arguments: A): F[Long] = counted(lookup, Columns.arguments(lookup, arguments))

  /** How many of the rows of `lookup`'s read model that it matches with `arguments` hold each element that it counts
    * them by, and, if it asks for it, the highest value among those. An element that none of them holds is missing. An
    * inline read model reflects every command that returned before. Like [[count]], it reads no row's state.
    *
    * Compiles only for a lookup of a read model of this store's event model. An argument that no two stores compare
    * alike is a [[Defect.Incomparable]], and an element or a highest value that doesn't read through its schema a
    * [[Defect.UndecodableCount]].
    */
  def lookup[N <: String, K, S, A, E, C](lookup: Lookup[N, K, S, A, Lookup.Counted[E, C]])(using
      Store.Looks[X, N, S, K]
  )(arguments: A): F[Map[E, C]] =
    lookup.answer match
      case Lookup.Answer.Counts(counting) => countedPer(lookup, counting, Columns.arguments(lookup, arguments))

  /** The rows `lookup` matches with `arguments` as JSON, as a scenario holds them, in the order it answers with them.
    */
  private[grimm] def rows[K, S](
      lookup: Lookup[?, K, S, ?, ?],
      arguments: List[io.circe.Json]
  ): F[List[Lookup.Row[K, S]]] =
    val single = lookup.answer == Lookup.Answer.Single
    // Two rows are enough to tell a single lookup's defect apart
    found(lookup, arguments, after = None, limit = Option.when(single)(2))
      .map(_.map(_._2))
      .flatTap: rows =>
        F.raiseWhen(single && rows.sizeIs > 1)(Defect.Ambiguous(lookup.readModel.id, lookup.name))

  /** The `page` of rows `lookup` matches with `arguments` as JSON, as a scenario holds them. */
  private[grimm] def page[K, S](
      lookup: Lookup[?, K, S, ?, ?],
      arguments: List[io.circe.Json],
      page: Page
  ): F[Paged[Lookup.Row[K, S]]] =
    val orderings = lookup.orderings.map(ordering => ordering -> Columns.holds(ordering))
    F.raiseWhen(page.size < 1)(Defect.Unpageable(page.size)) *>
      page.after
        .traverse(Columns.after(lookup, _))
        .liftTo[F](Defect.ForeignCursor(lookup.readModel.id, lookup.name))
        .flatMap: after =>
          // One more row than the page holds tells whether another page follows, but for the largest page, which holds
          // every row there can be
          val limit = Option.when(page.size < Int.MaxValue)(page.size + 1)
          found(lookup, arguments, after, limit).flatMap: found =>
            val (rows, rest) = found.splitAt(page.size)
            Option
              .when(rest.nonEmpty)(rows.lastOption)
              .flatten
              .traverse: (row, decoded) =>
                orderings
                  .traverse((ordering, holds) => Columns.cursor(ordering, holds, decoded.state))
                  .map(Cursor(_, row.key))
                  .leftMap(Defect.UndecodableRow(lookup.readModel.id, row.key, _))
                  .liftTo[F]
              .map(Paged(rows.map(_._2), _))

  /** How many rows `lookup` matches with `arguments` as JSON, as a scenario holds them. */
  private[grimm] def counted(lookup: Lookup[?, ?, ?, ?, ?], arguments: List[io.circe.Json]): F[Long] =
    comparable(lookup, arguments).flatMap(backend.count(lookup.readModel.id, lookup.name, _))

  /** What `lookup`, which counts its rows by `counting`, says of each element that the rows it matches with `arguments`
    * hold, given as JSON, as a scenario holds them.
    */
  private[grimm] def countedPer[E, C](
      lookup: Lookup[?, ?, ?, ?, ?],
      counting: Lookup.Counting[?, E, C],
      arguments: List[io.circe.Json]
  ): F[Map[E, C]] =
    comparable(lookup, arguments)
      .flatMap(backend.countPer(lookup.readModel.id, lookup.name, _))
      .flatMap: counted =>
        Columns
          .counts(counting, counted)
          .leftMap(Defect.UndecodableCount(lookup.readModel.id, lookup.name, _))
          .liftTo[F]

  /** The `arguments` of `lookup` as the backend compares them, `None` for a filter that is left out. One that no two
    * stores compare alike is a [[Defect.Incomparable]].
    */
  private def comparable(
      lookup: Lookup[?, ?, ?, ?, ?],
      arguments: List[io.circe.Json]
  ): F[List[Option[io.circe.Json]]] =
    Columns
      .comparable(lookup, arguments)
      .leftMap(Defect.Incomparable(lookup.readModel.id, lookup.name, _))
      .liftTo[F]

  /** The rows `lookup` matches, each as the backend answered it and decoded. */
  private def found[K, S](
      lookup: Lookup[?, K, S, ?, ?],
      arguments: List[io.circe.Json],
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[(Backend.Row, Lookup.Row[K, S])]] =
    val readModel = lookup.readModel
    comparable(lookup, arguments)
      .flatMap(backend.lookup(readModel.id, lookup.name, _, after, limit))
      .flatMap(_.traverse(row => F.fromEither(Store.decoded(readModel, row)).tupleLeft(row)))

  /** The state of `readModel`'s row for the printed `key`, as a scenario names it. */
  private[grimm] def fetch[S](readModel: ReadModel[?, S, ?, ?, ?, ?], key: List[String]): F[S] =
    states(readModel, List(key)).map(stateAt => stateAt(key))

  /** The state of `readModel`'s row for each of the printed `keys`, all as of one moment: the projection's initial
    * state for one without a row.
    */
  private def states[S](
      readModel: ReadModel[?, S, ?, ?, ?, ?],
      keys: List[List[String]]
  ): F[List[String] => S] =
    val names = readModel.projection.keptBy.map(_.name)
    val tags = keys.flatMap(names.zip(_)).map((name, value) => Tag(name, value))
    tags.traverse_(Store.taggable).liftTo[F] *> backend
      .rows(readModel.id, keys)
      .flatMap: rows =>
        rows
          .traverse: row =>
            Store.row(readModel, row.state).bimap(Defect.UndecodableRow(readModel.id, row.key, _), row.key -> _)
          .liftTo[F]
      .map(_.toMap.withDefaultValue(readModel.projection.initial))

  /** Waits until `readModel`'s runner caught it up past `position`, such as an [[Accepted]] command's, so that what it
    * answers next holds every event up to there. Gives up as a [[Timeout]] after [[Store.Settings.timeout]]. It looks
    * at the read model's checkpoint every [[Store.Settings.poll]], so it ends even on a position whose event the read
    * model doesn't handle, and on any node, whichever runs the runners.
    *
    * Compiles only for an async read model of this store's event model: an inline one holds every command that returned
    * already.
    */
  def await[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple](
      readModel: ReadModel[N, S, K, D, M, L],
      position: Position
  )(using Store.Reads[X, ReadModel[N, S, K, D, M, L]], Store.Awaits[D]): F[Either[Timeout, Unit]] =
    passing(Runners.checkpoint(backend, readModel.id), position)

  /** Waits until the erasure runner passed `position`, such as an [[Accepted]] erasure command's, so that every subject
    * an erasure event up to there names is erased: its key is destroyed, and every read model row that held its values
    * holds them shredded. Gives up as a [[Timeout]] after [[Store.Settings.timeout]]. It looks at the runner's
    * checkpoint every [[Store.Settings.poll]], so it ends on any position, and on any node, whichever runs the runners.
    */
  def awaitErasure(position: Position): F[Either[Timeout, Unit]] =
    passing(backend.registry.map(_.get(erasure.id).map(_.checkpoint)), position)

  /** Waits until `checkpoint` is at or past `position`, looking every [[Store.Settings.poll]], or gives up as a
    * [[Timeout]] after [[Store.Settings.timeout]].
    */
  private def passing(checkpoint: F[Option[Position]], position: Position): F[Either[Timeout, Unit]] =
    def passed: F[Unit] =
      checkpoint.flatMap(checkpoint =>
        if checkpoint.exists(_ >= position) then F.unit else F.sleep(settings.poll) *> passed
      )
    F.race(F.sleep(settings.timeout), passed).map(_.leftMap(_ => Timeout(settings.timeout)))

  /** Runs the store's runners while the resource is in use, as [[runners(ports:P)*]] does, for an event model whose
    * automations call no port.
    */
  def runners(using Store.Unported[EventModel.Ports[X]]): Resource[F, Unit] = running(Map.empty)

  /** Runs the store's runners while the resource is in use: one loop per async read model, which catches it up from its
    * checkpoint whenever events came after it, the erasure runner, which erases the subjects that erasure events name,
    * and one per automation that the settings don't switch off, which handles the events that trigger it, each looking
    * every [[Store.Settings.poll]] once it is at the head. They run on one node at a time, the one that holds the
    * store's runner lock. Every other node that runs them stands by, and takes the lock once its holder releases it,
    * which it does when its resource is released, or lets its lease expire.
    *
    * An automation calls its port through the handler `ports` names it by: `(Translator = translate, Mailer = mail)`,
    * each a [[io.taig.grimm.Port.Handler]]. Compiles only if `ports` binds every port the event model's automations
    * call. It handles up to its concurrency window's events at once, and moves its checkpoint only past the events
    * whose earlier events are all handled as well.
    *
    * A runner that fails, such as on a fold that throws, a rejection an automation doesn't drop or a port that raises
    * an error, records the failure where every node sees it and tries again after its backoff, for good, never skipping
    * the event it fails at. The other runners go on.
    *
    * Reports taking and losing the runner lock, a runner backing off and resuming to the store's signal handler, as
    * [[Signal.Runner]]s, and what the automations drop and skip, as [[Signal.Automation]]s.
    *
    * Once another application version took the store over, the runners stop for good, although the resource stays in
    * use, and the store reports a [[Signal.Tenure.Replaced]] (ADR 0056).
    */
  inline def runners[P <: AnyNamedTuple](ports: P): Resource[F, Unit] =
    Store.Bound.check[EventModel.Ports[X], P, F]
    running(Store.Bound.handlers[P, F](ports))

  /** Runs the store's runners, calling the ports through `handlers`. */
  @publicInBinary
  private[store] def running(handlers: Store.Handlers[F]): Resource[F, Unit] =
    val automations = enabled.map(looping(_, handlers))
    Resource
      .eval(ids.next)
      .flatMap: node =>
        Resource
          .make(
            F.start(Runners.run(backend, commits, asynchronous, erasure, automations, settings, node, now, signal))
          )(_.cancel)
          .void

  /** Runs every async read model, the erasure runner and every automation that the settings don't switch off until all
    * of them are idle at the head, as [[settle(ports:P)*]] does, for an event model whose automations call no port.
    */
  def settle(using Store.Unported[EventModel.Ports[X]]): F[Unit] = settling(Map.empty)

  /** Runs every async read model, the erasure runner and every automation that the settings don't switch off, its port
    * bound to the handler `ports` names it by, until all of them are idle at the same head: what an automation's
    * command appends is handled in turn, by the read models, the erasure runner and any automation it triggers. It ends
    * once a round of all of them appended nothing.
    *
    * It is what a test does in place of the runners, to observe what they lead to without waiting: "one registration
    * sends exactly one mail". It takes no runner lock, so it runs beside no runners. Anything that would stop a runner,
    * such as a rejection an automation doesn't drop, or a port that raises an error, is raised.
    */
  inline def settle[P <: AnyNamedTuple](ports: P): F[Unit] =
    Store.Bound.check[EventModel.Ports[X], P, F]
    settling(Store.Bound.handlers[P, F](ports))

  /** Settles every runner, calling the ports through `handlers`. */
  @publicInBinary
  private[store] def settling(handlers: Store.Handlers[F]): F[Unit] =
    def round: F[Unit] =
      for
        before <- backend.head
        _ <- settleReadModels
        _ <- enabled.traverse_(automation =>
          window(automation, handlers, settings.automation(automation.name).concurrency).iterateUntil(identity)
        )
        after <- backend.head
        _ <- round.whenA(after != before)
      yield ()
    round

  /** What the store's runners are doing, read from the backend, so every node answers alike, whichever runs them: the
    * head, the node that holds the runner lock, the runner of each async read model, then of each automation, in the
    * order the event model declares them, and the erasure runner last. An automation is [[Status.State.Disabled]] if
    * this node's settings switch it off, the one thing status reads from them. A runner's oldest pending event is the
    * first one after its checkpoint. Who holds the runner lock and how long that event has waited since it was recorded
    * are both judged at one time, read from this node's clock.
    */
  val status: F[Status] =
    val ids = asynchronous.map(readModel => RunnerId.ReadModel(readModel.id)) ++
      model.automations.map(automation => RunnerId.Automation(automation.name)) :+ erasure.id
    for
      // The registry once, before the head, so that every runner is read at the same moment and none is past the head
      registry <- backend.registry
      head <- backend.head
      asked <- now
      runnerLock <- backend.runnerLockHolder(asked)
      runners <- ids.traverse: id =>
        registry
          .get(id)
          .liftTo[F](IllegalStateException(s"The runner $id isn't registered"))
          .flatMap(registration => runner(id, registration.checkpoint, registration.failure, head, asked))
          .map: status =>
            id match
              case RunnerId.Automation(name) if !settings.automation(name).enabled =>
                status.copy(state = Status.State.Disabled)
              case _ => status
    yield Status(head, runnerLock, runners)

  /** The status of the runner `id` at `checkpoint`, which failed as `failure` says, if it did, with the store at `head`
    * and its oldest pending event's wait measured up to `asked`.
    */
  private def runner(
      id: RunnerId,
      checkpoint: Position,
      failure: Option[Backend.Failure],
      head: Position,
      asked: Instant
  ): F[Status.Runner] =
    oldestPending(checkpoint, head).map: recorded =>
      Status.Runner(
        id,
        checkpoint,
        // Qualified, as `scala.concurrent.duration.Duration` is imported
        recorded.map(recorded => java.time.Duration.between(recorded, asked).toNanos.max(0).nanoseconds),
        failure.fold(Status.State.Running)(failure => Status.State.BackingOff(failure.position, failure.exception))
      )

  /** The time the first event after `checkpoint` and up to `head` was recorded, if there is one. */
  private def oldestPending(checkpoint: Position, head: Position): F[Option[Instant]] =
    if checkpoint >= head then F.pure(None)
    else backend.read(Query.All, checkpoint, head).head.map(_.recorded).compile.last

  /** The runner of `automation`, which handles every event that triggers it through its window, calling its port
    * through `handlers`. It fails at the event it stopped at, the event what the automation declares threw at, with the
    * class of what was thrown, the event its port didn't answer, with the class of what the handler raised, or the
    * event that doesn't decode, and anything else at the checkpoint.
    */
  private def looping(
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
      handlers: Store.Handlers[F]
  ): Runners.Looped[F] =
    Runners.Looped(
      RunnerId.Automation(automation.name),
      window(automation, handlers, settings.automation(automation.name).concurrency),
      {
        case Defect.Undropped(_, position, _) => F.pure(position)
        case Unreactable(_, position)         => F.pure(position)
        case Defect.Undecodable(position, _)  => F.pure(position)
        case Unanswered(_, _, position)       => F.pure(position)
        case _                                => checkpointOf(automation.name)
      }
    )

  /** Takes one step of `automation`, which calls no port, as [[step(automation:*,ports:Ps)*]] does. */
  def step[N <: String, T <: String, A, S, P <: Tuple, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[N, T, A, S, P, I, E, Sup, M]
  )(using
      Store.Reacts[X, Automation[N, T, A, S, P, I, E, Sup, M]],
      Store.Unported[P]
  ): F[Reaction[Automation.Request[P], List[Event[Any, M]]]] =
    stepping(automation, Map.empty)

  /** Takes one step of `automation`: handles the next event after its checkpoint that triggers it, as
    * [[io.taig.grimm.Reaction.step]] does, and moves the checkpoint past it, or moves the checkpoint to the head and is
    * [[io.taig.grimm.Reaction.Idle]] if no event triggers it. It reads the automation's decision model at the head,
    * unguarded, and calls its port through the handler `ports` names it by. The command it issues has its `fresh`
    * values derived from the event's id, and what it accepted holds the envelopes of the events it appended.
    *
    * The append and the checkpoint's move are two steps (ADR 0004): if the step fails between them, the next one
    * handles the same event again. A reaction that stops the automation, a rejection it doesn't drop, or a port whose
    * handler raised, is returned as it is, and the checkpoint stays where it was. What the automation declares throwing
    * is raised as [[io.taig.grimm.Unreactable]], and the checkpoint stays as well.
    *
    * Compiles only for an automation of this store's event model, and only if `ports` binds the port it calls, if any.
    * The runners handle these events on their own, several at once if the settings say so; a test takes them one at a
    * time, whatever the settings, even of an automation they switch off.
    */
  inline def step[
      N <: String,
      T <: String,
      A,
      S,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M,
      Ps <: AnyNamedTuple
  ](
      automation: Automation[N, T, A, S, P, I, E, Sup, M],
      ports: Ps
  )(using
      Store.Reacts[X, Automation[N, T, A, S, P, I, E, Sup, M]]
  ): F[Reaction[Automation.Request[P], List[Event[Any, M]]]] =
    Store.Bound.check[P, Ps, F]
    stepping(automation, Store.Bound.handlers[Ps, F](ports))

  /** One step of `automation`, calling its port through `handlers`. */
  @publicInBinary
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[store] def stepping[A, S, P <: Tuple, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, P, I, E, Sup, M],
      handlers: Store.Handlers[F]
  ): F[Reaction[Automation.Request[P], List[Event[Any, M]]]] =
    val id = RunnerId.Automation(automation.name)
    val stepped = for
      head <- backend.head
      checkpoint <- checkpointOf(automation.name)
      next <- triggering(automation, checkpoint, head).take(1).compile.last
      reaction <- next match
        case None =>
          Registry.advance(id, checkpoint, head).on(backend).whenA(checkpoint < head).as(Reaction.Idle)
        case Some(stored) =>
          handle(automation, stored, handlers, supplied = None).flatTap: reaction =>
            Registry.advance(id, checkpoint, stored.position).on(backend).unlessA(reaction.stops)
    yield reaction
    // The automation built every request through the declaration of the port `P` holds
    stepped.map(_.asInstanceOf[Reaction[Automation.Request[P], List[Event[Any, M]]]])

  /** Appends `trigger`, a reaction scenario's, and handles it as one step of `automation` does, calling its port
    * through `handlers` and pinning the command's supplied values to `supplied`, if it issues one. It never reads or
    * moves a checkpoint. A trigger that doesn't decode against the event model is refused, and nothing is appended.
    */
  private[grimm] def react[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      trigger: Store.Stored,
      handlers: Store.Handlers[F],
      supplied: Option[Sup]
  ): F[Either[String, Reaction[Any, List[Event[Any, M]]]]] =
    backend.head.flatMap: before =>
      seed(List(trigger)).flatMap:
        _.traverse: _ =>
          backend.head.flatMap: after =>
            // The trigger read back as every event is, revealed, so a subject erased before it reads shredded
            backend
              .read(Query.All, before, after)
              .chunks
              .evalMap(reveal)
              .unchunks
              .compile
              .lastOrError
              .flatMap(handle(automation, _, handlers, supplied))

  /** Handles every event after `automation`'s checkpoint that triggers it, up to the head, up to `concurrency` of them
    * at once, calling its port through `handlers`. The checkpoint moves past an event only once it and every event
    * before it are handled, so a slow event holds it while later ones finish, and no event is left behind: whatever
    * comes after the checkpoint is handled again after a crash. Once every event is handled, the checkpoint moves to
    * the head it read the events up to. Each event reads the decision model at the head as it is when it is handled,
    * after whatever the events before it appended.
    *
    * True if it reached the head, so there is nothing to do for now. False if another node moved the checkpoint, so the
    * next one goes on from where that one left it. Anything that stops the automation is raised, its checkpoint at or
    * before the event it stopped at.
    */
  private def window[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      handlers: Store.Handlers[F],
      concurrency: Int
  ): F[Boolean] =
    val name = automation.name
    def advance(from: Option[Position], to: Position): F[Option[Position]] =
      from.flatTraverse(from =>
        Registry.advance(RunnerId.Automation(name), from, to).on(backend).map(Option.when(_)(to))
      )
    for
      head <- backend.head
      checkpoint <- checkpointOf(name)
      reached <-
        if checkpoint >= head then F.pure(Some(checkpoint))
        else
          triggering(automation, checkpoint, head)
            .parEvalMap(concurrency): stored =>
              handle(automation, stored, handlers, supplied = None)
                .flatMap(stop(automation, stored.position))
                .as(stored.position)
            // In the order of the events, each once it and every one before it are handled
            .evalScan(Option(checkpoint))(advance)
            .takeWhile(_.isDefined, takeFailure = true)
            .compile
            .lastOrError
            .flatMap(reached => if reached.exists(_ < head) then advance(reached, head) else F.pure(reached))
    yield reached.isDefined

  /** The events that trigger `automation` after `after` and up to `upTo`, revealed as they are read. */
  private def triggering(
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
      after: Position,
      upTo: Position
  ): Stream[F, StoredEvent] =
    backend.read(Query.Items(NonEmptyList.one(automation.trigger)), after, upTo).chunks.evalMap(reveal).unchunks

  /** Raises `reaction` of `automation` to the event at `position` if it stops the automation, as a runner records it: a
    * rejection it doesn't drop as a [[Defect.Undropped]], and a port that didn't answer as [[Unanswered]]. Every
    * reaction that stops the automation raises, so none moves on past its event.
    */
  private def stop(automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?], position: Position)(
      reaction: Reaction[Any, ?]
  ): F[Unit] = reaction match
    case Reaction.Undropped(_, rejected) =>
      F.raiseError(Defect.Undropped(automation.name, position, rejected.rejection.name))
    case Reaction.Unanswered(_, cause) =>
      automation.port
        .liftTo[F](IllegalStateException(s"The automation ${automation.name} calls no port, yet one didn't answer it"))
        .flatMap(port => F.raiseError(Unanswered(automation.name, port.name, position)(cause)))
    case _ => F.unit

  /** Handles `stored`, an event that triggers `automation`, as [[io.taig.grimm.Reaction.step]] does, without moving the
    * checkpoint: reads the decision model at the head as it is now, after whatever the events handled before it
    * appended, calls the port through the handler `handlers` holds for it, and runs the command, with its supplied
    * values pinned to `supplied` if there are any, else derived from the event's id and the automation's name. Reports
    * what it skips and drops.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def handle[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      stored: StoredEvent,
      handlers: Store.Handlers[F],
      supplied: Option[Sup]
  ): F[Reaction[Any, List[Event[Any, M]]]] =
    val position = stored.position
    def answer(request: Any): F[Any] =
      automation.port
        .flatMap(port => handlers.get(port.name))
        .liftTo[F](IllegalStateException(s"The port of the automation ${automation.name} isn't bound"))
        .flatMap(handler => F.defer(handler(request)))
    def execute(
        command: Command[?, I, ?, ?, E, ?, Sup, M],
        input: I,
        metadata: M
    ): F[Either[Rejected[String], List[Event[Any, M]]]] =
      supplied
        .fold(supply(command, Some(stored.id -> automation.name)))(F.pure)
        .flatMap(run(command)(input, _, metadata))
        // A command's outcome other than acceptance is a rejection, its own or a constraint's
        .map(_.bimap(_.asInstanceOf[Rejected[String]], _.events))
    for
      event <- F.fromEither(Store.decode(model.events, automation.metadata)(stored))
      head <- backend.head
      // Binding the model reads the event's data, which happens before `F` runs
      read = reading(automation.metadata, backend.read(_, after = Position.start, upTo = head))
      reaction <- F.defer(Reaction.step(automation, event)(read, answer, execute))
      _ <- reaction match
        case Reaction.Skipped(_)           => signal(Signal.Automation.Skipped(automation.name, position))
        case Reaction.Dropped(_, rejected) =>
          signal(Signal.Automation.Dropped(automation.name, position, rejected.rejection.name))
        case _ => F.unit
    yield reaction

  /** The checkpoint of the automation named `name`, which acquiring the store registered. */
  private def checkpointOf(name: String): F[Position] =
    backend.registry
      .map(_.get(RunnerId.Automation(name)).map(_.checkpoint))
      .flatMap(_.liftTo[F](IllegalStateException(s"The automation $name isn't registered")))

  /** Reads the events that any of `items` selects through `read`, which gives them as they are stored, revealed and
    * decoded with the metadata `schema`. A tag whose value no store holds is a [[Defect.Untaggable]].
    */
  private def reading[M](schema: Metadata[M], read: Query => Stream[F, StoredEvent])(
      items: NonEmptyList[QueryItem]
  ): F[List[Event[Any, M]]] =
    items.traverse_(_.tags.toList.traverse_(Store.taggable)).liftTo[F] *> read(Query.Items(items)).chunks
      .evalMap(reveal)
      .unchunks
      .evalMap(event => F.fromEither(Store.decode(model.events, schema)(event)))
      .compile
      .toList

  /** Runs the erasure runner, then catches every async read model up to the head, as a scenario does before it observes
    * what the store answers, never running an automation.
    */
  private[grimm] val settleReadModels: F[Unit] =
    erasure.settle *> backend.head.flatMap: head =>
      asynchronous.traverse_(commits.catchUpTo(_, head, settings.batch, _ => F.unit))

  /** Executes `command` with the `supplied` values pinned, as a scenario does. */
  private[grimm] def run[I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[?, I, Rep, S, E, Rej, Sup, M]
  )(input: I, supplied: Sup, metadata: M): F[Either[Rej | EventModel.Refusals[X, E], Accepted[Rep, M]]] =
    type Ended = Either[Rej | EventModel.Refusals[X, E], Accepted[Rep, M]]

    /** Decides on what `read` reads up to `head`, and commits what it emits through `commit`: what the command ends in,
      * or a conflict if `commit` finds that something it decided on changed.
      */
    def attempt(head: Position, read: Query => Stream[F, StoredEvent])(
        commit: (NonEmptyList[NewEvent], Option[AppendCondition]) => F[Either[Backend.Conflict, NonEmptyList[Position]]]
    ): F[Either[Backend.Conflict, Ended]] =
      for
        // `flatMap` alone may turn what the command throws into something `F` can't handle, such as a defect of ZIO's
        decided <- Interpreter.execute(model)(command)(input, supplied, metadata)(reading(command.metadata, read)):
          [Y] => (value: () => Y) => F.catchNonFatal(value())
        result <- decided match
          case Left(rejection)                                => F.pure(Right(Left(rejection)))
          case Right(Interpreter.Decision(accept, condition)) =>
            NonEmptyList.fromList(accept.events) match
              // Nothing to append, so nothing to guard: the command is decided at the head it read
              case None          => F.pure(Right(Right(Accepted(accept.reply, Nil, head))))
              case Some(emitted) =>
                append(command.metadata, metadata, emitted)(commit(_, condition.map(AppendCondition(_, head))))
                  .map(_.map(envelopes => Right(Accepted(accept.reply, envelopes.toList, envelopes.last.position))))
      yield result

    /** An attempt that reads without the store-wide lock, so other commands don't wait for it while it reads, and
      * conflicts if what it read changed before it appends.
      */
    val racing =
      backend.head.flatMap: head =>
        attempt(head, backend.read(_, after = Position.start, upTo = head))(commits.append)

    /** An attempt that holds the store-wide lock from before it reads until it has appended. Nothing else appends
      * meanwhile, so it appends without a condition.
      */
    val locked =
      backend.appending: transaction =>
        transaction.head.flatMap: head =>
          val read =
            (query: Query) => Stream.evals(transaction.events(query, after = Position.start, upTo = head, limit = None))
          attempt(head, read)((events, _) => commits.append(transaction)(events, condition = None))

    /** The attempt numbered `number` and, if it conflicts, those after it, up to the last one. */
    def attempts(number: Int): F[Ended] =
      if number > settings.retries then
        locked.flatMap:
          _.leftMap(_ => IllegalStateException(s"${command.name} appended without a condition, yet conflicted"))
            .liftTo[F]
      else
        racing.flatMap:
          case Right(ended)           => F.pure(ended)
          case Left(Backend.Conflict) => signal(Signal.Command.Retried(command.name, number)) *> attempts(number + 1)

    // What it reads may fail on what another application version wrote, once that took the store over
    attempts(number = 1).onError(_ => Tenured.confirm(backend))

  /** Appends `events` of the event model's event set with `metadata`, as one unconditional batch that no decision
    * guards: the history a test starts from. They are encoded, tagged and stamped like every other append. One of
    * another event type than the event set's one of its name is a [[io.taig.grimm.ForeignEvent]], and nothing is
    * appended.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def seed(metadata: EventModel.Meta[X])(events: Emitted[EventModel.EventTypeNames[X] & String]*): F[Unit] =
    // `model` is the `X` this store was acquired with, whose metadata is `Meta[X]`
    seed(model.events.metadata.asInstanceOf[Metadata[EventModel.Meta[X]]], events.toList.map(_ -> metadata))

  /** Appends `events`, each with its own metadata, as one unconditional batch. */
  private def seed[M](schema: Metadata[M], events: List[(Emitted[String], M)]): F[Unit] =
    // The interpreter checks what a decision returns, which these events don't come from
    model.events.foreign(events.map(_._1)).traverse_(F.raiseError[Unit]) *> NonEmptyList
      // An empty append never reaches the backend
      .fromList(events)
      .traverse_ : batch =>
        batch
          .traverse((event, metadata) => stamp(schema, metadata, event).map(_.event))
          .flatMap(seal)
          .flatMap(commits.append(_, condition = None))

  /** Appends `events` as the releases that wrote them stored them, as one unconditional batch: a scenario's history,
    * possibly at older versions. Each is read through its event type and upcast to the current version only to derive
    * its tags; its data and metadata are stored in their [[NormalForm]], its version and id as they are, and its time
    * recorded to the microsecond. Refuses the batch, appending nothing, if one of them doesn't decode against the event
    * model, or has a tag that its tag type doesn't read again.
    */
  private[grimm] def seed(events: List[Store.Stored]): F[Either[String, Unit]] =
    events
      .traverse: event =>
        model.events
          .find(event.eventType)
          .toRight(s"The event set has no event type ${event.eventType}")
          .flatMap(tagged(_, event))
      .traverse(stored => NonEmptyList.fromList(stored).traverse_(seal(_).flatMap(commits.append(_, condition = None))))

  private def tagged[A](eventType: EventType[?, A, ?], event: Store.Stored): Either[String, NewEvent] =
    val recorded = DateTime.truncated(event.recorded)
    val (data, metadata) = (NormalForm(event.data), NormalForm(event.metadata))
    for
      (current, _) <- Store
        .upcast(eventType, model.events.metadata, event.version, data, metadata, event.id, recorded)
      tags <- Store.tags(eventType, current)
    yield NewEvent(event.id, event.eventType, event.version, tags, data, metadata, recorded)

  /** Encodes `events` through their event types, stamps each with an id, the time recorded and `metadata`, encrypts
    * their personal values and appends them through `commit`, returning their envelopes, with the data and metadata as
    * every read of them answers.
    */
  private def append[M](
      schema: Metadata[M],
      metadata: M,
      events: NonEmptyList[Emitted[String]]
  )(
      commit: NonEmptyList[NewEvent] => F[Either[Backend.Conflict, NonEmptyList[Position]]]
  ): F[Either[Backend.Conflict, NonEmptyList[Event[Any, M]]]] =
    events
      .traverse(stamp(schema, metadata, _))
      .flatMap: stamped =>
        seal(stamped.map(_.event))
          .flatMap(commit)
          .map(_.map(stamped.zip(_).map((stamped, position) => stamped.at(position))))

  /** `event` as it is appended with `metadata`: stamped with a new id and the time it is recorded, which is now. */
  private def stamp[M](schema: Metadata[M], metadata: M, event: Emitted[String]): F[Store.Stamped[M]] =
    (ids.next, now).flatMapN((id, recorded) => Store.stamp(schema, metadata, event, id, recorded).liftTo[F])

  /** The values the runtime supplies to `command`, minted once per execution so every retry decides with the same. A
    * command an automation issues for a `trigger`, the event's id and the automation's name, is supplied `fresh` values
    * derived from them, so the event delivered again mints the same.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def supply[Sup <: AnyNamedTuple](
      command: Command[?, ?, ?, ?, ?, ?, Sup, ?],
      trigger: Option[(UUID, String)] = None
  ): F[Sup] =
    command.supplies
      .traverse[F, Any]:
        case (_, _: Supply.Now)             => now.widen
        case (name, fresh: Supply.Fresh[?]) =>
          val minted = trigger.fold(ids.next)((id, automation) => F.pure(Ids.derived(id, automation, name)))
          minted.flatMap: id =>
            JsonTextDecoder
              .decode(fresh.schema, id.toString)
              .fold(violations => F.raiseError(Defect.Unsuppliable(name, violations.toString)), F.pure)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])

object Store:
  /** Refuses `event` if it holds what no store does, in its data, its metadata, its tags or the time it was recorded.
    */
  private def storable(event: NewEvent): Either[Defect.Unstorable, Unit] =
    val recorded = Either.cond(DateTime.held(event.recorded), (), "a time before the year 1 or after the year 9999")
    val tags = event.tags.traverse_ : tag =>
      Storable.text(tag.show) *>
        tag.value.traverse_(Limits.tag).leftMap(held => s"a value of ${tag.tagType} with $held")
    (recorded *> tags *> List(event.data, event.metadata).traverse_(Storable.json))
      .leftMap(Defect.Unstorable(event.eventType, _))

  /** `events` with their personal values encrypted under `keys`, as a store appends them. An event that holds what no
    * store does is a [[Defect.Unstorable]], raised before anything is encrypted.
    */
  private[store] def seal[F[_]](keys: KeyStore[F], random: SecureRandom[F])(events: NonEmptyList[NewEvent])(using
      F: Sync[F]
  ): F[NonEmptyList[NewEvent]] =
    events.traverse_(storable).liftTo[F] *> Encryption.seal(keys, random)(events)

  /** `event` as it is appended with `metadata`: encoded, with the `id` and the time `recorded` it is given. One that
    * its event type, the metadata's `schema` or the tag type of one of its tags wouldn't read again is a
    * [[Defect.Unreadable]].
    */
  private[store] def stamp[M](
      schema: Metadata[M],
      metadata: M,
      event: Emitted[String],
      id: UUID,
      recorded: Instant
  ): Either[Defect.Unreadable, Stamped[M]] =
    val eventType = event.eventType
    val stamped = for
      data <- kept(eventType.schema, event.data).leftMap(broken => s"its data breaks $broken")
      metadata <- kept(schema.schema, metadata).leftMap(broken => s"its metadata breaks $broken")
      tags <- tags(eventType, event.data)
    yield Stamped(
      NewEvent(id, eventType.name, eventType.version, tags, data.json, metadata.json, recorded),
      data.value,
      metadata.value
    )
    stamped.leftMap(Defect.Unreadable(eventType.name, _))

  /** An event about to be appended: as a backend stores it, but for its personal values, which are encrypted next, and
    * its data and metadata as every read of it answers them.
    */
  final private[store] case class Stamped[M](event: NewEvent, data: Any, metadata: M):
    /** The envelope of this event, stored at `position`. */
    def at(position: Position): Event[Any, M] =
      Event(event.id, event.eventType, data, event.tags, position, event.recorded, metadata)

  /** What a store keeps of a value, its `json`, and the `value` that every read of it answers. */
  final private case class Kept[A](json: io.circe.Json, value: A)

  /** `value` as a store keeps it through `schema`, or the constraints it breaks, if the schema doesn't read what it
    * wrote: otter's encoder writes a value that its decoder refuses, such as a `Double` that isn't finite, or one that
    * breaks a constraint the schema declares (ADR 0038). It is read as every later read will find it, in its
    * [[NormalForm]] (ADR 0040).
    */
  private def kept[A](schema: io.taig.otter.Json[A], value: A): Either[String, Kept[A]] =
    val json = NormalForm(JsonCirce.encoder(schema)(value))
    JsonCirceDecoder.decode(schema, json).toEither.bimap(broken, Kept(json, _))

  /** The tags of an event of `eventType` that holds `data`, or the constraints that the value of one breaks, if its tag
    * type doesn't read it again, as every fold of a row kept by it does.
    */
  private def tags[A](eventType: EventType[?, A, ?], data: A): Either[String, List[Tag]] =
    eventType.selectors
      .traverse_ : selector =>
        selector.schema.traverse_ : schema =>
          selector
            .derive(data)
            .flatMap(_.value)
            .traverse_(value => JsonTextDecoder.decode(schema, value).toEither)
            .leftMap(violations => s"its tag ${selector.tagType} breaks ${broken(violations)}")
      .as(eventType.tagsOf(data))

  /** The constraints `violations` report, as their schema declares them. Neither what broke them, nor a parser's words
    * for it, nor where it was found, since an object's keys may be personal as well.
    */
  private def broken(violations: Violations): String =
    def constraints(violations: Violations): List[String] = violations match
      case Violations.Root(values, found) => found.toList.map(_.constraint.show) ++ values.values.flatMap(constraints)
      case Violations.Namespace(values)   => values.toSortedMap.values.toList.flatMap(constraints)
    constraints(violations).distinct.mkString(", ")

  /** Refuses `tag`, which a read is by, if no store holds its value. */
  private def taggable(tag: Tag): Either[Defect.Untaggable, Unit] =
    tag.value
      .traverse_(value => Storable.text(value) *> Limits.tag(value))
      .leftMap(Defect.Untaggable(tag.tagType, _))

  /** An event as a release of the application stored it: its event type, the version its data is written in, the data
    * and metadata as JSON, its id and the time it was recorded.
    */
  final private[grimm] case class Stored(
      eventType: String,
      version: Int,
      data: io.circe.Json,
      metadata: io.circe.Json,
      id: UUID,
      recorded: Instant
  )

  /** A stored event as the interpreter and every fold receive it: read through its event type at the version it is
    * stored in and upcast to the current one, with its stored tags. Undecodable is a [[Defect]].
    */
  private[store] def decode[M](events: Events[?, ?], schema: Metadata[M])(
      event: StoredEvent
  ): Either[Defect.Undecodable, Event[Any, M]] =
    val decoded = for
      eventType <- events.find(event.eventType).toRight(s"The event set has no event type ${event.eventType}")
      (data, metadata) <- upcast(eventType, schema, event.version, event.data, event.metadata, event.id, event.recorded)
    yield Event(event.id, event.eventType, data, event.tags, event.position, event.recorded, metadata)
    decoded.leftMap(Defect.Undecodable(event.position, _))

  /** The current version's data of an event of `eventType` whose `data` is stored at `version`, read by that version's
    * reader and upcast with the envelope it is stored with, and its decoded metadata.
    */
  private def upcast[A, M](
      eventType: EventType[?, A, ?],
      schema: Metadata[M],
      version: Int,
      data: io.circe.Json,
      metadata: io.circe.Json,
      id: UUID,
      recorded: Instant
  ): Either[String, (A, M)] =
    val decode: [S] => io.taig.otter.Json.Reader[S] => Either[String, S] =
      [S] => (reader: io.taig.otter.Json.Reader[S]) => JsonCirce.decoder(reader).decodeJson(data).leftMap(_.getMessage)
    for
      decodedMetadata <- JsonCirce.decoder(schema.schema).decodeJson(metadata).leftMap(_.getMessage)
      current <- eventType.read(version, Recorded(id, recorded, decodedMetadata))(decode)
    yield (current, decodedMetadata)

  /** The read models of `model` as a backend keeps them: each routes an event to every combination of its values of the
    * projection's kept-by tag types, or to the one row of a global projection, and steps a row by decoding the event
    * and the row, folding, and encoding the state again, unless its schema wouldn't read it again (ADR 0040) or it
    * holds what no store does.
    */
  private[grimm] def readModels[M](model: EventModel[?, ?, ?, ?, ?, ?, M]): List[Backend.ReadModel] =
    model.readModels.map(backend(model.events, model.events.metadata, _))

  private def backend[N <: String, S, K, D <: Delivery, M](
      events: Events[?, ?],
      metadata: Metadata[M],
      readModel: ReadModel[N, S, K, D, M, ?]
  ): Backend.ReadModel =
    val projection = readModel.projection
    val columns = Columns.derived(readModel)
    def part(part: Lookup.Part[S]) = Backend.Part(part.kind, part.path)
    Backend.ReadModel(
      readModel.id,
      Fingerprint(readModel),
      readModel.delivery,
      projection.keptBy.map(_.name),
      projection.handles,
      Columns.backend(readModel),
      readModel.lookups.map(lookup =>
        val counting =
          lookup.counting.map(counting => Backend.Counting(counting.per.path, counting.highestAt.map(_.path)))
        Backend.Lookup(lookup.name, lookup.filters.map(part), lookup.orderings.map(part), counting)
      ),
      event => projection.keys(event.tags),
      new Backend.Stepping[S]:
        override def read(json: io.circe.Json): Either[Backend.Unstepped, S] =
          Store.row(readModel, json).leftMap(reason => Backend.Unstepped(s"The row doesn't decode: $reason"))

        override def step(
            state: Option[S],
            stored: StoredEvent,
            key: List[String]
        ): Either[Backend.Unstepped, Backend.Stepped[S]] =
          for
            event <- decode(events, metadata)(stored).leftMap(defect => Backend.Unstepped(defect.getMessage))
            typed <- projection.key(key).leftMap(Backend.Unstepped(_))
            folded <- Either
              .catchNonFatal(projection.fold(state.getOrElse(projection.initial), event, typed))
              .leftMap(error => Backend.Unstepped(s"The handler failed: $error", Some(error)))
            row <- kept(readModel.schema, folded)
              .leftMap(broken => Backend.Unstepped(s"The row wouldn't be read again: it breaks $broken"))
            _ <- Storable
              .json(row.json)
              .leftMap(held => Backend.Unstepped(s"The row holds $held, which no store holds"))
            // From the state as it is read again, which is what a lookup answers with
            written <- Either
              .catchNonFatal(Columns.write(columns, row.value))
              .leftMap(error => Backend.Unstepped(s"A column failed: $error", Some(error)))
              .flatMap(_.leftMap(reason => Backend.Unstepped(s"A column failed: $reason")))
          yield Backend.Stepped(row.value, row.json, written)
    )

  /** `row` of `readModel` with its key and state decoded, or a [[Defect.UndecodableRow]]. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def decoded[K, S](
      readModel: ReadModel[?, S, K, ?, ?, ?],
      row: Backend.Row
  ): Either[Defect.UndecodableRow, Lookup.Row[K, S]] =
    val decoded = for
      // The projection reads a key of the tag type it is kept by, which is what the read model is fetched by
      key <- readModel.projection.key(row.key).map(_.asInstanceOf[K])
      state <- Store.row(readModel, row.state)
    yield (key = key, state = state)
    decoded.leftMap(Defect.UndecodableRow(readModel.id, row.key, _))

  /** The state a row of `readModel` holds as `state`, read through the read model's state schema. */
  private def row[S](readModel: ReadModel[?, S, ?, ?, ?, ?], state: io.circe.Json): Either[String, S] =
    JsonCirce.decoder(readModel.schema).decodeJson(state).leftMap(_.getMessage)

  /** Operational settings, which are kept out of the event model, so tuning never changes a fingerprint.
    *
    * @param retries
    *   how often a command decides again after something it read changed before it appended: three, so it makes up to
    *   four attempts. The last one holds the store-wide lock while it reads, decides and appends, so nothing changes
    *   under it, and every other append waits for it. With none, every command's only attempt does
    * @param batch
    *   how many events one step of a catch-up folds at most, in one commit with its checkpoint
    * @param poll
    *   how long a runner that caught up to the head, a runner waiting for the runner lock, or a wait, waits before it
    *   looks at the store again
    * @param lease
    *   how long the runner lock is held without being renewed, which its holder does three times as often
    * @param backoff
    *   how long a failing runner waits before it tries again
    * @param timeout
    *   how long [[Store.await]] waits before it gives up as a [[Timeout]]
    * @param automations
    *   the settings of the automations, by name: one not named here runs one event at a time
    */
  final case class Settings(
      retries: Int = 3,
      batch: Int = 1000,
      poll: FiniteDuration = 250.milliseconds,
      lease: FiniteDuration = 30.seconds,
      backoff: Settings.Backoff = Settings.Backoff(),
      timeout: FiniteDuration = 10.seconds,
      automations: Map[String, Settings.Automation] = Map.empty
  ):
    /** The settings of the automation named `name`: its own, or the defaults. */
    def automation(name: String): Settings.Automation = automations.getOrElse(name, Settings.Automation())

  object Settings:
    /** Every setting at its default: three retries, batches of a thousand events, polling four times a second, a lease
      * of half a minute, a backoff from a second up to a minute, and waits of ten seconds.
      */
    val default: Settings = Settings()

    /** How the runners run the automation named by its key in [[Settings.automations]].
      *
      * @param concurrency
      *   how many events that trigger it it handles at once, one by default, taken in the order they were appended. It
      *   moves its checkpoint past an event only once it and every event before it are handled, so a crash makes it
      *   handle again what came after its checkpoint, and never skips an event. With one, it handles them strictly in
      *   order: a port-only automation is then an ordered, at-least-once outbox
      * @param enabled
      *   whether it runs at all. Switched off, it stays registered and keeps its checkpoint, so once it is switched on
      *   again it handles every event that triggered it meanwhile
      */
    final case class Automation(concurrency: Int = 1, enabled: Boolean = true)

    /** A failing runner waits `initial` before its first retry, and twice as long before each next one, but never
      * longer than `limit`. It retries for good: it never skips the event it fails at.
      */
    final case class Backoff(initial: FiniteDuration = 1.second, limit: FiniteDuration = 1.minute):
      /** How long to wait after the `failures`th failure in a row, counting from 1. */
      def after(failures: Int): FiniteDuration =
        Iterator.iterate(initial.min(limit))(wait => (wait * 2).min(limit)).drop((failures - 1).max(0).min(64)).next()

  /** The store of `model` over the key store and the backend `backend` builds, the backend opened for the model's read
    * models, which the store folds with the reveal pass over those keys, ready to serve. Refuses an event model that
    * [[EventModel#validate]] finds violations in, a read model with two parts that would write one column in two ways,
    * as a [[Defect.Conflicting]], one that ranges over or orders by values that aren't scalars, as a
    * [[Defect.Unorderable]], or read models whose columns, tables, views or indexes can't be named apart, as a
    * [[Defect.Unnameable]], and settings that give an automation a concurrency window of no event, as a
    * [[Defect.Windowless]], all before it acquires the backend. Then:
    *
    *   1. refuses to start if an event type of which the store holds an event declares other tags than were recorded
    *      for it last, as a [[Defect.Retagged]]
    *   1. refuses to start if a declared read model's stored version has another fingerprint, as a
    *      [[Defect.Unversioned]]
    *   1. takes the store over if another application version holds it, or none does, once every write that runs
    *      already has ended, and joins the nodes that hold it otherwise (ADR 0056)
    *   1. reports every stored version of a read model that isn't declared, as a [[Signal.Startup.Undeclared]], and
    *      keeps it
    *   1. builds each declared version that isn't stored from the start, and catches the stored ones up to the head,
    *      reporting each batch of a version that isn't current yet as a [[Signal.Startup.BuildProgress]]
    *   1. makes each declared version current and drops the version it replaces, reporting each one that wasn't current
    *      as a [[Signal.Startup.Built]]
    *   1. registers the erasure runner for what the event model's erasure event types erase at the start, unless it is
    *      registered, and deletes the registration of any other erasure runner, so declaring an erasure event type to
    *      erase anything else starts from the start
    *   1. registers every declared automation that isn't registered at the head, so it ignores what came before, keeps
    *      the checkpoint of one that is, whatever changed in its declaration, and deletes the registration of every
    *      automation that isn't declared, so one added again later starts at the head
    *   1. records the [[Tagging]] of every declared event type, which the next start is held to
    *
    * One application version holds a store at a time (ADR 0010, ADR 0056): what the model declares of the store's
    * contents, but for commands, constraints and what automations do. From the takeover on, every write of a store that
    * was opened by another version is refused as a [[Defect.Replaced]], and its runners stop for good. It reports that
    * once, as a [[Signal.Tenure.Replaced]]: its process has to go out of service, and must not be started again, as it
    * would take the store back.
    *
    * `signals` receives everything the store reports: what acquiring reports, and later each time a command decides
    * again, what its runners report (ADR 0025), and that another application version took the store over. It is called
    * inline, and anything it raises is ignored.
    */
  def apply[F[_]](using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      backend: Backend.Factory[F],
      settings: Settings = Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] =
    NonEmptyList.fromList(model.validate) match
      case Some(violations) => Resource.raiseError[F, Store[F, X], Throwable](Defect.InvalidModel(violations))
      case None             =>
        val declared = readModels(model)
        model.readModels
          .collectFirstSome(Columns.conflict)
          .orElse(model.readModels.collectFirstSome(Columns.unorderable))
          .orElse(Names.refusal(declared))
          .orElse(windowless(model, settings)) match
          case Some(refused) => Resource.raiseError[F, Store[F, X], Throwable](refused)
          case None          => serve(model, backend, declared, settings, signals)

  /** The first automation of `model` whose settings give it a concurrency window of fewer than one event. */
  private def windowless(model: EventModel[?, ?, ?, ?, ?, ?, ?], settings: Settings): Option[Defect.Windowless] =
    model.automations
      .map(automation => automation.name -> settings.automation(automation.name).concurrency)
      .collectFirst { case (name, concurrency) if concurrency < 1 => Defect.Windowless(name, concurrency) }

  private def serve[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?]](
      model: X,
      backend: Backend.Factory[F],
      declared: List[Backend.ReadModel],
      settings: Settings,
      signals: Signal => F[Unit]
  )(using F: Async[F]): Resource[F, Store[F, X]] =
    // Anything the handler raises, even before it returns an effect, is ignored
    val signal: Signal => F[Unit] = signal => F.defer(signals(signal)).voidError
    for
      keys <- backend.keys
      random <- Resource.eval(SecureRandom.javaSecuritySecureRandom[F])
      // The reveal pass over the store's keys, which every read of events goes through before it decodes them
      reveal = Encryption.reveal(keys)
      unchecked <- backend.open(declared)
      // Only what goes through this one is refused once another application version holds the store
      opened <- Resource.eval(hold(unchecked, model, declared, reveal).flatMap(Tenured(unchecked, _, signal)))
      // What the store commits to its backend, folding the read models it keeps with its reveal pass
      commits = Commits(opened, declared, reveal)
      _ <- Resource.eval(acquire(opened, commits, declared, settings, signal))
      _ <- Resource.eval(register(opened, ErasureRunner.id(model.erasing), model.automations.map(_.name), settings))
      // Only once nothing refuses the start anymore, so a refused one never holds the release before it to these tags
      _ <- Resource.eval(opened.transaction(_.record(Tagging.of(model))))
    yield new Store(model, opened, declared, keys, reveal, commits, settings, signal, random)

  /** The tenure in which `model`'s application version holds the store: the one that holds it already, if another node
    * of that version began it, or a new one, which ends that of the version before (ADR 0056).
    *
    * It refuses the start before it begins one, as a [[Defect.Retagged]] or a [[Defect.Unversioned]], so a refused
    * start leaves the store to the version that holds it. It judges what is stored without keeping anyone from writing,
    * as that may read every event. The takeover then only judges the events that were appended meanwhile. If a read
    * model version, a tagging or the first event of an event type was stored meanwhile, such as by an import it had to
    * wait for, all of it is judged again.
    */
  private def hold[F[_]](
      backend: Backend[F],
      model: EventModel[?, ?, ?, ?, ?, ?, ?],
      declared: List[Backend.ReadModel],
      reveal: Encryption.Reveal[F]
  )(using F: Async[F]): F[Backend.Tenure] =
    val version = Fingerprint.application(model, backend.format)
    def held(tenure: Option[Backend.Tenure]): Option[Backend.Tenure] = tenure.filter(_.version == version)

    /** The tenure begun once no transaction runs, or the one that another node of this version began meanwhile. None if
      * the store holds something else by then than the `versions` and `eventTypes` that were judged, with the events up
      * to `judged`.
      */
    def takeOver(
        judged: Position,
        versions: List[Backend.Version],
        eventTypes: List[Backend.EventType]
    ): F[Option[Backend.Tenure]] =
      backend.takingOver: transaction =>
        def appended(query: Query): Stream[F, StoredEvent] =
          Stream.evals(transaction.head.flatMap(transaction.events(query, after = judged, _, limit = None)))
        for
          joined <- transaction.tenure.map(held)
          unchanged <- (transaction.versions, transaction.eventTypes).mapN: (stored, recorded) =>
            stored.toSet == versions.toSet && recorded.toSet == eventTypes.toSet
          tenure <-
            if joined.isDefined || !unchanged then F.pure(joined)
            else refuseRetagged(model, reveal, eventTypes)(appended) *> transaction.begin(version).map(Some(_))
        yield tenure

    def attempt: F[Backend.Tenure] =
      for
        judged <- backend.head
        versions <- backend.versions
        eventTypes <- backend.eventTypes
        _ <- refuseRetagged(model, reveal, eventTypes)(backend.read(_, after = Position.start, upTo = judged))
        _ <- unversioned(declared, versions).traverse_(F.raiseError[Unit])
        joined <- backend.transaction(_.tenure).map(held)
        settled <- if joined.isDefined then F.pure(joined) else takeOver(judged, versions, eventTypes)
        tenure <- settled.fold(attempt)(F.pure)
      yield tenure

    attempt

  /** The refusal of those among `declared` whose stored version, among `stored`, has another fingerprint, if any. */
  private def unversioned(
      declared: List[Backend.ReadModel],
      stored: List[Backend.Version]
  ): Option[Defect.Unversioned] =
    val fingerprints = stored.map(version => version.id -> version.fingerprint).toMap
    NonEmptyList
      .fromList(declared.filter(readModel => fingerprints.get(readModel.id).exists(_ != readModel.fingerprint)))
      .map(changed => Defect.Unversioned(changed.map(_.id)))

  /** Refuses the event types of `model` whose tags changed since `stored` was recorded, if the store holds events of
    * them, as a [[Defect.Retagged]]. One that has no tagging recorded is new, or its store was last started before it
    * recorded any, so it is taken as it is declared.
    *
    * A tag that is derived from another field is only refused if it gives an event that `read` finds another tag. A new
    * version may keep the same value in another field, which its upcaster knows and a path doesn't tell.
    */
  private def refuseRetagged[F[_]](
      model: EventModel[?, ?, ?, ?, ?, ?, ?],
      reveal: Encryption.Reveal[F],
      stored: List[Backend.EventType]
  )(read: Query => Stream[F, StoredEvent])(using F: Async[F]): F[Unit] =
    val recorded = stored.filter(_.holds).map(eventType => eventType.name -> eventType.tagging).toMap
    model.events.types
      .traverseFilter: eventType =>
        recorded
          .get(eventType.name)
          .toList
          .flatMap(_.changes(Tagging(eventType)))
          .filterA:
            case Defect.Retagged.Change.Moved(tagType, _, _) => moves(model, reveal, eventType, tagType)(read)
            case _                                           => F.pure(true)
          .map(NonEmptyList.fromList(_).map(Defect.Retagged.Changed(eventType.name, _)))
      .flatMap(NonEmptyList.fromList(_).traverse_(changed => F.raiseError(Defect.Retagged(changed))))

  /** Whether `read` finds an event of `eventType`, one of `model`, that carries other tags of the tag type `tagType`
    * than its data gives it now. Reads them up to the first one that does, and all of them if none does.
    */
  private def moves[F[_], A](
      model: EventModel[?, ?, ?, ?, ?, ?, ?],
      reveal: Encryption.Reveal[F],
      eventType: EventType[?, A, ?],
      tagType: String
  )(read: Query => Stream[F, StoredEvent])(using F: Async[F]): F[Boolean] =
    val query = Query.Items(NonEmptyList.one(QueryItem(NonEmptySet.one(eventType.name: String), tags = Set.empty)))
    def tags(tags: List[Tag]): Set[Tag] = tags.filter(_.tagType == tagType).toSet
    read(query).chunks
      .evalMap(reveal)
      .unchunks
      .evalMap: event =>
        upcast(eventType, model.events.metadata, event.version, event.data, event.metadata, event.id, event.recorded)
          .bimap(Defect.Undecodable(event.position, _), (data, _) => tags(eventType.tagsOf(data)) != tags(event.tags))
          .liftTo[F]
      .exists(identity)
      .compile
      .lastOrError

  /** Registers the erasure runner `erasure` at the start unless it is registered, then deletes the registrations that
    * aren't declared, any other erasure runner's and those of the automations that aren't among `automations`, so one
    * added again later starts at the head, then reads the head and registers every one among them that isn't registered
    * there, all as [[Registry]] decides. A lost insert means another node registered it. A lost delete waits the
    * `settings`' poll, reads the registry again and tries again while the registration exists.
    */
  private def register[F[_]](
      backend: Backend[F],
      erasure: RunnerId.Erasure,
      automations: List[String],
      settings: Settings
  )(using F: Async[F]): F[Unit] =
    def deleting: F[Unit] =
      backend.registry
        .map(Registry.undeclared(_, erasure, automations))
        .flatMap(_.traverse(_.on(backend)))
        .flatMap(deleted => (F.sleep(settings.poll) *> deleting).unlessA(deleted.forall(identity)))
    for
      _ <- backend.registry.flatMap(Registry.erasure(_, erasure).traverse_(_.on(backend)))
      _ <- deleting
      head <- backend.head
      registry <- backend.registry
      _ <- Registry.missing(registry, automations, head).traverse_(_.on(backend))
    yield ()

  /** Brings the `declared` read models' versions to the head, catching them up through `commits`, and makes them
    * current, all before the store serves.
    */
  private def acquire[F[_]](
      backend: Backend[F],
      commits: Commits[F],
      declared: List[Backend.ReadModel],
      settings: Settings,
      signal: Signal => F[Unit]
  )(using
      F: Async[F]
  ): F[Unit] =
    for
      stored <- backend.versions.map(_.map(version => version.id -> version).toMap)
      _ <- stored.keys.toList
        .filterNot(id => declared.exists(_.id.name == id.name))
        .traverse_(id => signal(Signal.Startup.Undeclared(id)))
      current = (readModel: Backend.ReadModel) => stored.get(readModel.id).exists(_.current)
      _ <- declared.traverse_ : readModel =>
        for
          _ <- backend.transaction(_.register(readModel)).unlessA(stored.contains(readModel.id))
          head <- backend.head
          progress = (reached: Position) =>
            signal(Signal.Startup.BuildProgress(readModel.id, reached, head)).unlessA(current(readModel))
          _ <- commits.catchUpTo(readModel, head, settings.batch, progress)
        yield ()
      // Only once every version is built, so a failing build replaces nothing. A failing replacement leaves the read
      // models replaced before it current: each one's replacement is atomic, acquire as a whole isn't
      _ <- declared.traverse_ : readModel =>
        backend.transaction(_.replace(readModel)) *> signal(Signal.Startup.Built(readModel.id))
          .unlessA(current(readModel))
    yield ()

  /** Proof that a read model delivered by `D` is caught up after the append, so a caller can await it. */
  @implicitNotFound(
    "${D} is in the same commit as the append, so it holds every write already: only async can be awaited"
  )
  sealed trait Awaits[D]

  object Awaits:
    given Awaits[Delivery.Async.type] = new Awaits[Delivery.Async.type] {}

  /** Proof that a lookup answered by `Q` answers with every row it matches at once, as `of` gathers them. */
  @implicitNotFound("A lookup answered by ${Q} is paged: it takes the page it answers with")
  sealed trait Whole[Q[_]]:
    def of[X](rows: List[X]): Q[X]

  object Whole:
    /** The evidence for `Q` in scope. */
    def apply[Q[_]](using whole: Whole[Q]): Whole[Q] = whole

    /** A `single` lookup answers with the first row, the only one it doesn't raise a defect for. */
    given Whole[Option]:
      override def of[X](rows: List[X]): Option[X] = rows.headOption

    /** A `list` lookup answers with every row. */
    given Whole[List]:
      override def of[X](rows: List[X]): List[X] = rows

  /** Proof that `C`, a command without its schemas, is one of the commands of the event model `X`, whether that one is
    * given its schemas or not.
    */
  @implicitNotFound("${C} isn't a command of the event model ${X}")
  sealed trait Executes[X, C]

  object Executes:
    given [X, C] => (C <:< Tuple.Union[Tuple.Map[EventModel.Commands[X], Command.Executable]]) => Executes[X, C] =
      new Executes[X, C] {}

  /** Proof that the event model `X` has a read model named `N` whose state is `S` and whose key is `K`: its lookups are
    * among those a store of `X` answers. Read model names are unique within an event model.
    */
  @implicitNotFound("The event model ${X} has no read model named ${N} with the state ${S} and the key ${K}")
  sealed trait Looks[X, N, S, K]

  object Looks:
    given [X, N, S, K] => (Has[EventModel.ReadModels[X], N, S, K] =:= true) => Looks[X, N, S, K] =
      new Looks[X, N, S, K] {}

    /** Whether one of the read models `R` is named `N`, with the state `S` and the key `K`. */
    type Has[R <: Tuple, N, S, K] <: Boolean = R match
      case ReadModel[N, S, K, ?, ?, ?] *: ? => true
      case ? *: t                           => Has[t, N, S, K]
      case EmptyTuple                       => false

  /** What answers the ports the automations call, each by the port's name: a [[io.taig.grimm.Port.Handler]], with its
    * request and response erased.
    */
  type Handlers[F[_]] = Map[String, Any => F[Any]]

  /** Proof that the automations call none of the ports `Ps`, so nothing needs to bind them. */
  @implicitNotFound(
    "The automations call the ports ${Ps}, which nothing binds: name a handler of each among the ports, as (Name = handler)"
  )
  sealed trait Unported[Ps <: Tuple]

  object Unported:
    given Unported[EmptyTuple] = new Unported[EmptyTuple] {}

  /** How a named tuple binds the ports automations call, each to a handler of its requests under the port's name:
    * `(Translator = translate, Mailer = mail)` binds `Translator` and `Mailer`. It may bind more than they call. The
    * check lives in the inline methods that take the ports, because a given would be searched before the named tuple's
    * type is known.
    */
  object Bound:
    /** Fails to compile unless the named tuple `P` binds every port of `Ps` to a handler of its requests in `F`. */
    inline def check[Ps <: Tuple, P <: AnyNamedTuple, F[_]]: Unit =
      bound[Ps, NamedTuple.Names[P], NamedTuple.DropNames[P], F]

    /** The handlers `ports` holds, each by the name of the port it binds. */
    inline def handlers[P <: AnyNamedTuple, F[_]](ports: P): Handlers[F] =
      named(constValueTuple[NamedTuple.Names[P]].toList.map(_.toString), ports)

    /** The handlers `ports` holds under the names `names`, in order. */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def named[F[_]](names: List[String], ports: Any): Handlers[F] =
      // A named tuple is a tuple at run time, and each of its values is a handler of the port of its name
      names.zip(Several.elements(ports.asInstanceOf[Tuple]).map(_.asInstanceOf[Any => F[Any]])).toMap

    /** Fails to compile unless the values `Vs`, named `Ns`, hold a handler in `F` for every port of `Ps`. */
    private inline def bound[Ps <: Tuple, Ns <: Tuple, Vs <: Tuple, F[_]]: Unit = inline erasedValue[Ps] match
      case _: EmptyTuple  => ()
      case _: (h *: rest) => binds[Port.Name[h], Port.Request[h], Port.Response[h], rest, Ns, Vs, F]

    // The port by its match types, as the types an inline match binds in a pattern take no part in implicit search
    private inline def binds[N <: String, Q, R, Rest <: Tuple, Ns <: Tuple, Vs <: Tuple, F[_]]: Unit = summonFrom:
      case _: (Handler[Ns, Vs, N] <:< (Q => F[R])) => bound[Rest, Ns, Vs, F]
      case _                                       =>
        error(
          "The port " + constValue[N] + " isn't bound: name a handler of its requests among the ports, as (" +
            constValue[N] + " = handler)"
        )

    /** The value named `N` among the values `Vs`, named `Ns`, or [[Unbound]] if none is named `N`. */
    type Handler[Ns <: Tuple, Vs <: Tuple, N] = (Ns, Vs) match
      case (N *: ?, v *: ?)         => v
      case (? *: ns, ? *: vs)       => Handler[ns, vs, N]
      case (EmptyTuple, EmptyTuple) => Unbound

    /** What no handler is. */
    sealed trait Unbound

  /** Proof that `A` is one of the automations of the event model `X`. */
  @implicitNotFound("${A} isn't an automation of the event model ${X}")
  sealed trait Reacts[X, A]

  object Reacts:
    given [X, A] => (A <:< Tuple.Union[EventModel.Automations[X]]) => Reacts[X, A] = new Reacts[X, A] {}

  /** Proof that `R` is one of the read models of the event model `X`. */
  @implicitNotFound("${R} isn't a read model of the event model ${X}")
  sealed trait Reads[X, R]

  object Reads:
    given [X, R] => (R <:< Tuple.Union[EventModel.ReadModels[X]]) => Reads[X, R] = new Reads[X, R] {}
