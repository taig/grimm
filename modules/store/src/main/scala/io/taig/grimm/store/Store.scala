package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Resource
import cats.effect.Sync
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Comparison
import io.taig.grimm.Cursor
import io.taig.grimm.DateTime
import io.taig.grimm.Delivery
import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.grimm.Interpreter
import io.taig.grimm.Job
import io.taig.grimm.Limits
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
import java.util.concurrent.CancellationException
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.compiletime.constValueTuple
import scala.compiletime.summonAll
import scala.concurrent.duration.*

/** The typed store of the event model `X` over a [[Backend]]: everything the application does with its events and read
  * models goes through the model's declarations, which encode, decode and derive the tags. There is no raw append or
  * read.
  */
final class Store[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]] private (
    model: X,
    backend: Backend[F],
    node: Backend.Node[F],
    tenure: TenureNumber,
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
  private val now: F[Instant] = Time.now[F]

  /** The erasure runner over this store's keys and the read models it keeps. */
  private val erasure: ErasureRunner[F] = ErasureRunner(backend, commits, keys, model.erasing, readModels)

  /** The read models delivered asynchronously, which the runners catch up. */
  private val asynchronous: List[Backend.ReadModel] = readModels.filterNot(_.inline)

  /** The automations that the settings don't switch off, which the runners and [[settle]] run. */
  private val enabled: List[Automation[?, ?, ?, ?, ?, ?, ?, ?, ?]] =
    model.automations.filter(automation => settings.automation(automation.name).enabled)

  /** The jobs that the settings don't switch off, which the runners and [[settle]] run. */
  private val enabledJobs: List[Job[?, ?, ?, ?, ?, ?, ?, ?, ?]] =
    model.jobs.filter(job => settings.job(job.name).enabled)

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
  def get[N <: String, S, K, D <: Delivery, M](readModel: ReadModel[N, S, K, D, M], key: K)(using
      Store.Reads[X, ReadModel[N, S, K, D, M]]
  ): F[S] = fetch(readModel, readModel.projection.printed(key))

  /** The state of the one row of `readModel`, whose projection is global. */
  def get[N <: String, S, D <: Delivery, M](readModel: ReadModel[N, S, Unit, D, M])(using
      Store.Reads[X, ReadModel[N, S, Unit, D, M]]
  ): F[S] = get(readModel, ())

  /** The state of `readModel`'s row for `key` as the command `after` left it, whatever happened to the row since: what
    * [[get]] would have answered right after the command's append, before anything else. That goes for personal values
    * as well, so one that the command found revealed is, even if its subject was erased since.
    *
    * A row that the command folded none of its events into is read as [[get]] reads it, as of now, and so is every row
    * after a command that recorded nothing.
    *
    * Compiles only for an inline read model of this store's event model: no command folds into an async one, which
    * [[await]] waits for. `after` is a command that this store accepted.
    */
  def get[N <: String, S, K, D <: Delivery, M](
      readModel: ReadModel[N, S, K, D, M],
      key: K,
      after: Accepted[?, ?]
  )(using Store.Reads[X, ReadModel[N, S, K, D, M]], Store.LeavesRows[D]): F[S] =
    val printed = readModel.projection.printed(key)
    after
      .row(readModel.id, printed)
      .fold(fetch(readModel, printed))(row => Store.state(readModel, row).liftTo[F])

  /** The state of the one row of `readModel`, whose projection is global, as the command `after` left it. */
  def get[N <: String, S, D <: Delivery, M](
      readModel: ReadModel[N, S, Unit, D, M],
      after: Accepted[?, ?]
  )(using Store.Reads[X, ReadModel[N, S, Unit, D, M]], Store.LeavesRows[D]): F[S] = get(readModel, (), after)

  /** The state of `readModel`'s row for each of `keys`, as [[get]] answers it for one: the projection's initial state
    * for a key no event was folded into, and one entry for a key given twice. All of them are as of one moment, however
    * many keys there are, so the rows of an inline read model that one command changed are read all changed or all
    * unchanged.
    *
    * Compiles only for a read model of this store's event model. A row that doesn't decode is a [[Defect]], and so is a
    * key that no store holds, a [[Defect.Untaggable]]: either fails the whole read.
    */
  def getAll[N <: String, S, K, D <: Delivery, M](
      readModel: ReadModel[N, S, K, D, M],
      keys: Iterable[K]
  )(using Store.Reads[X, ReadModel[N, S, K, D, M]]): F[Map[K, S]] =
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
    rows(lookup, Comparison.arguments(lookup, arguments)).map(Store.Whole[Q].of)

  /** The `page` of rows of `lookup`'s read model that it matches with `arguments`, in the lookup's order, and a cursor
    * at its last row if more rows follow, which the next page starts after. The rows of a cursor's page that changed
    * since are where they are now: a row that moved to before the cursor is skipped, one that moved past it comes
    * again. A page of fewer than one row is a [[Defect.Unpageable]], a cursor that doesn't point into this lookup's
    * rows a [[Defect.ForeignCursor]], and an argument that no two stores compare alike a [[Defect.Incomparable]].
    */
  def lookup[N <: String, K, S, A](lookup: Lookup[N, K, S, A, Paged])(using
      Store.Looks[X, N, S, K]
  )(arguments: A, page: Page): F[Paged[Lookup.Row[K, S]]] =
    this.page(lookup, Comparison.arguments(lookup, arguments), page)

  /** The keys of the rows of `lookup`'s read model that it matches with `arguments`, in the lookup's order: of every
    * row, whether it answers with one row, every row or pages of them. Two rows that a `single` lookup matches are two
    * keys here, and no defect. An inline read model reflects every command that returned before.
    *
    * It reads no row's state, so it takes far less than the rows do where many match, and a row that wouldn't decode
    * has its key here as well. It is as of a moment of its own, so a row may be gone, or be another one, once it is
    * read by its key.
    *
    * Compiles only for a lookup of a read model of this store's event model. An argument that no two stores compare
    * alike is a [[Defect.Incomparable]], and a key that doesn't read a [[Defect.UndecodableRow]].
    */
  def lookupKeys[N <: String, K, S, A, Q[_]](lookup: Lookup[N, K, S, A, Q])(using
      Store.Looks[X, N, S, K]
  )(arguments: A): F[List[K]] =
    val readModel = lookup.readModel
    comparable(lookup, Comparison.arguments(lookup, arguments))
      .flatMap(backend.keys(readModel.id, lookup.name, _))
      .flatMap(_.traverse(Store.key(readModel, _)).liftTo[F])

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
  )(arguments: A): F[Long] = counted(lookup, Comparison.arguments(lookup, arguments))

  /** How many rows of `lookup`'s read model it matches with each of `arguments`, as [[count]] answers it for one: zero
    * for one that matches none, and one entry for one given twice. All of them are as of one moment, however many
    * arguments there are.
    *
    * Compiles only for a lookup of a read model of this store's event model. An argument that no two stores compare
    * alike is a [[Defect.Incomparable]], which fails the whole read.
    */
  def countAll[N <: String, K, S, A, Q[_]](lookup: Lookup[N, K, S, A, Q])(using
      Store.Looks[X, N, S, K]
  )(arguments: Iterable[A]): F[Map[A, Long]] =
    val distinct = arguments.toList.distinct
    counts(lookup, distinct.map(Comparison.arguments(lookup, _))).map(distinct.zip(_).toMap)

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
      case Lookup.Answer.Counts(counting) => countedPer(lookup, counting, Comparison.arguments(lookup, arguments))

  /** How much `lookup`, which is one of what is due, leaves to do at the time in `arguments`, its last one: how many of
    * the rows that its filters match are due by then and since when the first of them is, and how many are due later
    * and when the next one is. Each is none if there is no such row. All of it is as of one moment, and an inline read
    * model reflects every command that returned before.
    *
    * Like [[count]], it reads no row's state, and takes longer the more rows the filters match, whenever they are due.
    *
    * Compiles only for a lookup of a read model of this store's event model. An argument that no two stores compare
    * alike is a [[Defect.Incomparable]].
    */
  def backlog[N <: String, K, S, A](lookup: Lookup.Due[N, K, S, A, ?])(using
      Store.Looks[X, N, S, K]
  )(arguments: A): F[Backlog] =
    comparable(lookup, Comparison.arguments(lookup, arguments))
      .flatMap(backend.backlog(lookup.readModel.id, lookup.name, _))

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
    val orderings = lookup.orderings.map(ordering => ordering -> Comparison.holds(ordering))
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
    // The one count there is for the one that was asked for
    counts(lookup, List(arguments)).map(_.sum)

  /** How many rows `lookup` matches with each of `arguments`, in their order, all as of one moment. */
  private def counts(lookup: Lookup[?, ?, ?, ?, ?], arguments: List[List[io.circe.Json]]): F[List[Long]] =
    val comparable = Comparison.comparable(lookup)
    arguments
      .traverse(comparable)
      .leftMap(Defect.Incomparable(lookup.readModel.id, lookup.name, _))
      .liftTo[F]
      .flatMap(backend.count(lookup.readModel.id, lookup.name, _))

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
    Comparison
      .comparable(lookup)(arguments)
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
  private[grimm] def fetch[S](readModel: ReadModel[?, S, ?, ?, ?], key: List[String]): F[S] =
    states(readModel, List(key)).map(stateAt => stateAt(key))

  /** The state of `readModel`'s row for each of the printed `keys`, all as of one moment: the projection's initial
    * state for one without a row.
    */
  private def states[S](
      readModel: ReadModel[?, S, ?, ?, ?],
      keys: List[List[String]]
  ): F[List[String] => S] =
    val names = readModel.projection.keptBy.map(_.name)
    val tags = keys.flatMap(names.zip(_)).map((name, value) => Tag(name, value))
    tags.traverse_(Store.taggable).liftTo[F] *> backend
      .rows(readModel.id, keys)
      .flatMap: rows =>
        rows
          .traverse(row => Store.state(readModel, row).tupleLeft(row.key))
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
  def await[N <: String, S, K, D <: Delivery, M](
      readModel: ReadModel[N, S, K, D, M],
      position: Position
  )(using Store.Reads[X, ReadModel[N, S, K, D, M]], Store.Awaits[D]): F[Either[Timeout, Unit]] =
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
    * automations and jobs call no port.
    */
  def runners(using Store.Unported[EventModel.Ports[X]]): Resource[F, Unit] = running(Map.empty)

  /** Runs the store's runners while the resource is in use: one loop per async read model, which catches it up from its
    * checkpoint whenever events came after it, the erasure runner, which erases the subjects that erasure events name,
    * one per automation that the settings don't switch off, which handles the events that trigger it, and one per job
    * that they don't switch off, which works off the rows that are due. Once there is nothing to do, they ask the store
    * for nothing until any process appends something, a row or an event that was set aside is due, a pause is over, or
    * an hour passed (ADR 0067). They run on one node at a time, the one that holds the store's runner lock. Every other
    * node that runs them stands by, and asks for the lock every [[Store.Settings.standby]]. It gets it once its holder
    * gave it up, which it does when its resource is released, or is gone, however it ended (ADR 0066). A node that
    * loses its connection to the store loses the lock with it, and stops its runners until it holds the lock again.
    *
    * An automation or a job calls its port through the handler `ports` names it by: `(Translator = translate, Mailer =
    * mail)`, each a [[io.taig.grimm.Port.Handler]]. Compiles only if `ports` binds every port the event model's
    * automations and jobs call. It handles up to its concurrency window's events or rows at once.
    *
    * An automation sets an event aside that fails: one that its port didn't answer, whose command ended in a rejection
    * that it doesn't drop, or at which something it declares threw. It goes on with the next one, and tries that event
    * again after a pause that grows with each failure, for as long as it declares, or for good (ADR 0065). So a later
    * event may be handled before an earlier one. An event whose process died while it was handled failed as well, which
    * the node that runs the runners next finds out. One that is cut off as the runners stop didn't: it is handled again
    * at once by whoever runs them next. The runners don't wait for its port then, and stop within seconds even if the
    * store doesn't answer (ADR 0070).
    *
    * A job takes the most urgent of the rows that are due each time, so one that was asked for last may come first. A
    * row that fails for one of these reasons waits like such an event, and the job goes on with the other ones. A row
    * also fails if it is as it was after the attempt, as nothing but an event takes it off the list. Once it failed as
    * often as the job declares, the job gives it up: it issues its last command, without calling its port, and if that
    * fails, again after the longest pause, for good (ADR 0072). Once an event changed a row, it is another piece of
    * work, and what failed before doesn't count anymore (ADR 0071). So a job whose command changes a row and always
    * leaves it due never comes to an end, like an automation that triggers itself.
    *
    * If a port's handler raises a [[io.taig.grimm.Port.NotNow]], the automation or the job pauses until the time that
    * names, or for a minute and twice as long each next time, up to half an hour. It starts nothing until then, and no
    * event and no row failed. Every node sees the pause, and a restart doesn't end it (ADR 0069).
    *
    * Any other runner that fails, such as on a fold that throws, and an automation or a job if the store fails, records
    * the failure where every node sees it and tries again after its backoff, for good, never skipping the event it
    * fails at. The other runners go on.
    *
    * Reports taking and losing the runner lock, a runner backing off and resuming, and one that pauses and whose port
    * answers again to the store's signal handler, as [[Signal.Runner]]s, and what the automations drop, skip, set aside
    * and give up, and which events crashed, as [[Signal.Automation]]s. The same of the rows of the jobs are
    * [[Signal.Job]]s.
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
    // What an automation or a job fails at doesn't fail it, so what does is the store's failure: at no event, but at
    // the checkpoint
    val attempting = attemptRunners(handlers).map: runner =>
      Runners.Looped(runner.id, runner.steps, failedAt = _ => runner.checkpoint)
    Resource
      .make(
        F.start(Runners.run(backend, commits, asynchronous, erasure, attempting, settings, node, tenure, signal))
      )(running => Patience.last(running.cancel))
      .void

  /** Runs every async read model, the erasure runner, and every automation and job that the settings don't switch off
    * until all of them are idle at the head, as [[settle(ports:P)*]] does, for an event model whose automations and
    * jobs call no port.
    */
  def settle(using Store.Unported[EventModel.Ports[X]]): F[Settled] = settling(Map.empty)

  /** Runs every async read model, the erasure runner, and every automation and job that the settings don't switch off,
    * its port bound to the handler `ports` names it by, until all of them are idle at the same head: what the command
    * of an automation or a job appends is handled in turn, by the read models, the erasure runner, any automation it
    * triggers and any job whose lookup finds another row by then. It ends once a round of all of them appended nothing.
    *
    * It is what a test does in place of the runners, to observe what they lead to without waiting: "one registration
    * sends exactly one mail". It takes no runner lock, so it runs beside no runners: to whoever runs them, or settles
    * on another node, what this is handling crashed.
    *
    * An automation sets aside or gives up what fails, as it does while the runners run, and the answer says what did,
    * so a test that ignores it may miss a port that raises an error. An event that was set aside before is tried once
    * more if it is due by this node's clock, but none that failed while this settles. What fails any other runner, such
    * as a fold that throws, is raised, and so is what the store fails with.
    *
    * A job works off every row that is due by this node's clock, those that failed before included. It tries a row once
    * as it is, whatever came of that, and once more if an event changed the row and it is still due. If that was the
    * last attempt it declares, it gives the row up as well, and the answer says if that failed. So a job whose command
    * changes a row and always leaves it due never settles, like an automation that triggers itself.
    *
    * An automation or a job whose port asks to be left alone, or that pauses already as it did, is settled no further,
    * and the answer says until when it pauses (ADR 0069). The other ones go on.
    */
  inline def settle[P <: AnyNamedTuple](ports: P): F[Settled] =
    Store.Bound.check[EventModel.Ports[X], P, F]
    settling(Store.Bound.handlers[P, F](ports))

  /** Settles every runner, calling the ports through `handlers`. */
  @publicInBinary
  private[store] def settling(handlers: Store.Handlers[F]): F[Settled] =
    /** One round, in which each of the `runners` goes on from how far it came in the ones before. */
    def round(runners: List[(AttemptRunner[F, ?], AttemptRunner.Settling)]): F[Settled] =
      for
        before <- backend.head
        _ <- settleReadModels
        runners <- runners.traverse((runner, settling) => runner.settle(settling).tupleLeft(runner))
        after <- backend.head
        settled <-
          if after == before then
            val settled = runners.map((_, settling) => settling)
            F.pure(Settled(settled.flatMap(_.failed.sortBy(_.tried.position)), settled.flatMap(_.paused)))
          else round(runners)
      yield settled
    round(attemptRunners(handlers).tupleRight(AttemptRunner.Settling.nothing))

  /** What the store's runners are doing, read from the backend, so every node answers alike, whichever runs them: the
    * head, the node that holds the runner lock, the runner of each async read model, then of each automation and of
    * each job, in the order the event model declares them, and the erasure runner last. An automation or a job is
    * [[Status.State.Disabled]] if this node's settings switch it off, the one thing status reads from them, and keeps
    * what it set aside. Whether anything is due or pauses, and how long a runner's oldest pending event has waited
    * since it was recorded, is judged by this node's clock.
    *
    * It is read piece by piece, which holds nothing up: every checkpoint and pause as of one moment, then the head,
    * then the holder of the runner lock, and then what each runner attempts, one after the other. So an event that is
    * taken meanwhile may be shown as pending and as running, and what a node attempts that took the runner lock
    * meanwhile as crashed.
    */
  val status: F[Status] =
    for
      // The registry once, before the head, so that every runner is read at the same moment and none is past the head
      registry <- backend.registry
      head <- backend.head
      asked <- now
      // A node that stops takes back what it attempts, and then gives the lock up at once. So the lock comes first
      runnerLock <- backend.runnerLockHolder
      registered = (id: RunnerId) =>
        registry.get(id).liftTo[F](IllegalStateException(s"The runner $id isn't registered"))
      readModels <- asynchronous.traverse: readModel =>
        val id: RunnerId.ReadModel = RunnerId.ReadModel(readModel.id)
        registered(id).flatMap: registration =>
          progress(registration.checkpoint, untried = None, head, asked)
            .map(Status.Runner.ReadModel(id, _, Status.State.following(registration)))
      automations <- model.automations.traverse: automation =>
        val id: RunnerId.Automation = RunnerId.Automation(automation.name)
        val enabled = settings.automation(automation.name).enabled
        for
          registration <- registered(id)
          attempts <- backend.attempts(id, limit = Status.SetAside.listed)
          progress <- progress(registration.checkpoint, attempts.untried, head, asked)
        yield Status.Runner.Automation(
          id,
          progress,
          Status.State.attempting(registration, enabled, asked),
          Status.Attempts.of(attempts, runnerLock) { case Backend.Entry.Taken.Event(position) => position }
        )
      jobs <- model.jobs.traverse(job => registered(RunnerId.Job(job.name)).flatMap(shown(job, _, runnerLock, asked)))
      erasing <- registered(erasure.id).flatMap: registration =>
        progress(registration.checkpoint, untried = None, head, asked)
          .map(Status.Runner.Erasure(erasure.id, _, Status.State.following(registration)))
    yield Status(head, runnerLock, readModels ++ automations ++ jobs :+ erasing)

  /** What the status shows of `job`, with its runner registered as `registration` and the runner lock held by
    * `runnerLock`, as of `asked`.
    */
  private def shown[K, S](
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      registration: Backend.Registration,
      runnerLock: Option[UUID],
      asked: Instant
  ): F[Status.Runner] =
    def rows(attempts: Backend.Attempts): Status.Attempts[Status.Row] =
      Status.Attempts.of(attempts, runnerLock):
        case Backend.Entry.Taken.Row(key, position) => Status.Row(key, position)
    for
      arguments <- comparable(job.lookup, job.taking.arguments(asked))
      workload <- backend.workload(
        job.lookup.readModel.id,
        job.lookup.name,
        arguments,
        RunnerId.Job(job.name),
        job.attempts,
        at = asked,
        limit = Status.SetAside.listed
      )
    yield Status.Runner.Job(
      RunnerId.Job(job.name),
      workload.backlog,
      Status.State.attempting(registration, settings.job(job.name).enabled, asked),
      attempts = rows(workload.attempts),
      givingUp = rows(workload.givingUp)
    )

  /** How far a runner came that is at `checkpoint`, with the store at `head` and its oldest pending event's wait
    * measured up to `asked`. That is the first one after the checkpoint, or the one at `untried`, if the runner took it
    * already, but it is as if it had never tried it.
    */
  private def progress(
      checkpoint: Position,
      untried: Option[Position],
      head: Position,
      asked: Instant
  ): F[Status.Progress] =
    val after = (checkpoint :: untried.toList.map(position => Position(position.value - 1))).min
    val recorded =
      if after >= head then F.pure(None)
      else backend.read(Query.All, after, upTo = head).head.map(_.recorded).compile.last
    // Qualified, as `scala.concurrent.duration.Duration` is imported
    recorded
      .map(_.map(recorded => java.time.Duration.between(recorded, asked).toNanos.max(0).nanoseconds))
      .map(Status.Progress(checkpoint, _))

  /** The runner of `automation`, which calls its port through `handlers`. */
  private def runner[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      handlers: Store.Handlers[F]
  ): AttemptRunner[F, List[Event[Any, M]]] =
    AutomationRunner(
      backend,
      node.id,
      automation,
      settings.automation(automation.name),
      (stored, calling) =>
        // Revealed each time it is tried, so a subject that was erased meanwhile reads shredded
        Stream
          .emit(stored)
          .chunks
          .evalMap(reveal)
          .unchunks
          .compile
          .lastOrError
          .flatMap(
            handle(
              automation,
              _,
              handlers,
              supplied = None,
              Store.unreactable(automation.name, stored.position),
              calling
            )
          ),
      now,
      signal
    )

  /** The runner of `job`, which calls its port through `handlers`. */
  private def runner[K, S, E <: String, Sup <: AnyNamedTuple, L <: String, LS <: AnyNamedTuple, M](
      job: Job[?, K, S, ?, E, Sup, L, LS, M],
      handlers: Store.Handlers[F]
  ): AttemptRunner[F, List[Event[Any, M]]] =
    JobRunner(
      backend,
      node.id,
      job,
      readModels,
      settings.job(job.name),
      at => comparable(job.lookup, job.taking.arguments(at)),
      (taken, calling) =>
        attempt(job, taken, handlers, supplied = None, Store.unreactable(job.name, taken.position), calling),
      taken => giveUp(job, taken, supplied = None, Store.unreactable(job.name, taken.position)),
      now,
      signal
    )

  /** The runners of the automations and then of the jobs that the settings don't switch off, which call their ports
    * through `handlers`.
    */
  private def attemptRunners(handlers: Store.Handlers[F]): List[AttemptRunner[F, ?]] =
    enabled.map(runner(_, handlers)) ++ enabledJobs.map(runner(_, handlers))

  /** Takes one step of `automation`, which calls no port, as [[step(automation:*,ports:Ps)*]] does. */
  def step[N <: String, T <: String, A, S, P <: Tuple, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[N, T, A, S, P, I, E, Sup, M]
  )(using
      Store.Reacts[X, Automation[N, T, A, S, P, I, E, Sup, M]],
      Store.Unported[P]
  ): F[Reaction[Automation.Request[P], List[Event[Any, M]]]] =
    stepping(automation, Map.empty)

  /** Takes one step of `automation`: handles the event that is due for longest, one that it set aside or that was cut
    * off, and if there is none, the next event after its checkpoint that triggers it, as
    * [[io.taig.grimm.Reaction.step]] does. If there is neither, it is [[io.taig.grimm.Reaction.Idle]], with the
    * checkpoint at the head, and so it is while the automation pauses, wherever its checkpoint is. It reads the
    * automation's decision model at the head, unguarded, and calls its port through the handler `ports` names it by.
    * The command it issues has its `fresh` values derived from the event's id, and what it accepted holds the envelopes
    * of the events it appended.
    *
    * Taking the event, which moves the checkpoint past it, handling it, and saying that it is handled are steps of
    * their own (ADR 0065): if this fails between them, a later one handles the same event again. If the event fails, it
    * is set aside, or given up if the automation's time for it is over. If its port asks to be left alone, the
    * automation pauses (ADR 0069). A rejection that the automation doesn't drop, and a port whose handler raised, are
    * returned as they are. What the automation or its command declares throwing is raised as
    * [[io.taig.grimm.Unreactable]].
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
    runner(automation, handlers).step
      .flatMap(_.fold[F[Reaction[Any, List[Event[Any, M]]]]](F.pure(Reaction.Idle))(_.outcome.liftTo[F]))
      // The automation built every request through the declaration of the port `P` holds
      .map(_.asInstanceOf[Reaction[Automation.Request[P], List[Event[Any, M]]]])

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
              // What the command throws fails the run as it is, as in a command scenario
              .flatMap(handle(automation, _, handlers, supplied, Store.thrown, calling = identity))

  /** Handles `stored`, an event that triggers `automation`, as [[io.taig.grimm.Reaction.step]] does, without moving the
    * checkpoint: reads the decision model at the head as it is now, after whatever the events handled before it
    * appended, calls the port through the handler `handlers` holds for it, as `calling` lets it, and runs the command,
    * with its supplied values pinned to `supplied` if there are any, else derived from the event's id and the
    * automation's name. Reports what it skips and drops.
    */
  private def handle[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      stored: StoredEvent,
      handlers: Store.Handlers[F],
      supplied: Option[Sup],
      deciding: Interpreter.Evaluation[F],
      calling: F[Any] => F[Any]
  ): F[Reaction[Any, List[Event[Any, M]]]] =
    val position = stored.position
    val evaluate = Store.unreactable(automation.name, position)
    for
      event <- evaluate(() => Store.decode(model.events, automation.metadata)(stored)).flatMap(_.liftTo[F])
      head <- backend.head
      // Binding the model reads the event's data, which happens before `F` runs
      read = reading(automation.metadata, backend.read(_, after = Position.start, upTo = head), evaluate)
      reaction <- F.defer(
        Reaction.step(automation, event)(
          read,
          request => calling(answering(automation.name, automation.port, handlers)(request)),
          issuing(supplied, Ids.derived(stored.id, automation.name, _), deciding)
        )
      )
      _ <- reaction match
        case Reaction.Skipped(_)           => signal(Signal.Automation.Skipped(automation.name, position))
        case Reaction.Dropped(_, rejected) =>
          signal(Signal.Automation.Dropped(automation.name, position, rejected.rejection.name))
        case _ => F.unit
    yield reaction

  /** The rows that `job` takes at the time `at`, in the order it takes them and at most `limit` of them, each with the
    * position of the last event in it.
    */
  private[grimm] def due[K, S](
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      at: Instant,
      limit: Option[Int]
  ): F[List[Job.Taken[K, S]]] =
    found(job.lookup, job.taking.arguments(at), after = None, limit)
      .map(_.map((stored, row) => Job.Taken(row, stored.position)))

  /** One attempt of `job` at the row it took, `taken`, as a scenario makes it: what the command throws fails it as it
    * is, as in a command scenario, and every call of the port is made.
    */
  private[grimm] def attempt[K, S, E <: String, Sup <: AnyNamedTuple, M](
      job: Job[?, K, S, ?, E, Sup, ?, ?, M],
      taken: Job.Taken[K, S],
      handlers: Store.Handlers[F],
      supplied: Option[Sup]
  ): F[Reaction[Any, List[Event[Any, M]]]] =
    attempt(job, taken, handlers, supplied, Store.thrown, calling = identity)

  /** One attempt of `job` at the row it took, `taken`, as [[io.taig.grimm.Reaction.step]] makes it: reads the decision
    * model at the head as it is now, calls the port through the handler `handlers` holds for it, as `calling` lets it,
    * and runs the command, deciding as `deciding` does, with its supplied values pinned to `supplied` if there are any,
    * else derived from the job's name, the row's key and the position of the last event in it.
    */
  private def attempt[K, S, E <: String, Sup <: AnyNamedTuple, M](
      job: Job[?, K, S, ?, E, Sup, ?, ?, M],
      taken: Job.Taken[K, S],
      handlers: Store.Handlers[F],
      supplied: Option[Sup],
      deciding: Interpreter.Evaluation[F],
      calling: F[Any] => F[Any]
  ): F[Reaction[Any, List[Event[Any, M]]]] =
    reading(job, taken).flatMap: read =>
      val derived = derivedFor(job, taken, Ids.Issued.Attempt)
      // Binding the model reads the row, which happens before `F` runs
      F.defer(
        Reaction
          .step(job, taken)(
            read,
            request => calling(answering(job.name, job.port, handlers)(request)),
            [I] => (command, input: I, metadata) => issuing(supplied, derived, deciding)(command, input, metadata)
          )
          .flatTap(report(job, taken, _))
      )

  /** Gives up the row that `job` took, `taken`, as a scenario does: what the last command throws fails it as it is, as
    * in a command scenario.
    */
  private[grimm] def giveUp[K, S, E <: String, Sup <: AnyNamedTuple, M](
      job: Job[?, K, S, ?, ?, ?, E, Sup, M],
      taken: Job.Taken[K, S],
      supplied: Option[Sup]
  ): F[Reaction[Any, List[Event[Any, M]]]] = giveUp(job, taken, supplied, Store.thrown)

  /** Gives up the row that `job` took, `taken`, as [[io.taig.grimm.Reaction.givingUp]] does. It reads the decision
    * model and runs the last command as [[attempt]] does, whose derived values are others than those of an attempt.
    */
  private def giveUp[K, S, E <: String, Sup <: AnyNamedTuple, M](
      job: Job[?, K, S, ?, ?, ?, E, Sup, M],
      taken: Job.Taken[K, S],
      supplied: Option[Sup],
      deciding: Interpreter.Evaluation[F]
  ): F[Reaction[Any, List[Event[Any, M]]]] =
    reading(job, taken).flatMap: read =>
      val derived = derivedFor(job, taken, Ids.Issued.GivingUp)
      F.defer(
        Reaction
          .givingUp(job, taken)(
            read,
            [I] => (command, input: I, metadata) => issuing(supplied, derived, deciding)(command, input, metadata)
          )
          .flatTap(report(job, taken, _))
      )

  /** Reports that `job` skipped the row it took, `taken`, or dropped what its command ended in, if `reaction` says so.
    */
  private def report[K, S](
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      taken: Job.Taken[K, S],
      reaction: Reaction[Any, Any]
  ): F[Unit] =
    val key = keyOf(job, taken)
    reaction match
      case Reaction.Skipped(_)           => signal(Signal.Job.Skipped(job.name, key, taken.position))
      case Reaction.Dropped(_, rejected) =>
        signal(Signal.Job.Dropped(job.name, key, taken.position, rejected.rejection.name))
      case _ => F.unit

  /** The key of the row that `job` took, `taken`, as its read model is stored with it. */
  private def keyOf[K, S](job: Job[?, K, S, ?, ?, ?, ?, ?, ?], taken: Job.Taken[K, S]): List[String] =
    job.lookup.readModel.projection.printed(taken.row.key)

  /** What reads the decision model of `job` for the row it took, `taken`, at the head as it is now. */
  private def reading[K, S, M](
      job: Job[?, K, S, ?, ?, ?, ?, ?, M],
      taken: Job.Taken[K, S]
  ): F[NonEmptyList[QueryItem] => F[List[Event[Any, M]]]] =
    backend.head.map: head =>
      val evaluate = Store.unreactable(job.name, taken.position)
      reading(job.metadata, backend.read(_, after = Position.start, upTo = head), evaluate)

  /** What mints the `fresh` values of the `issued` command of `job` by their names, for the row it took, `taken`. */
  private def derivedFor[K, S](
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      taken: Job.Taken[K, S],
      issued: Ids.Issued
  ): String => UUID =
    Ids.derived(job.name, issued, keyOf(job, taken), taken.position, _)

  /** Answers a request that the automation or job `name` makes of its `port` through the handler `handlers` holds for
    * it.
    */
  private def answering(name: String, port: Option[Port[?, ?, ?]], handlers: Store.Handlers[F])(request: Any): F[Any] =
    port
      .flatMap(port => handlers.get(port.name))
      .liftTo[F](IllegalStateException(s"The port of $name isn't bound"))
      .flatMap(handler => Store.contained(F.defer(handler(request))))

  /** Runs the `command` that an automation or a job issues, with its supplied values pinned to `supplied` if there are
    * any, else with each `fresh` one `derived` by its name, deciding as `deciding` does.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def issuing[I, E <: String, Sup <: AnyNamedTuple, M](
      supplied: Option[Sup],
      derived: String => UUID,
      deciding: Interpreter.Evaluation[F]
  )(
      command: Command[?, I, ?, ?, E, ?, Sup, M],
      input: I,
      metadata: M
  ): F[Either[Rejected[String], List[Event[Any, M]]]] =
    supplied
      .fold(supply(command, Some(derived)))(F.pure)
      .flatMap(run(command, deciding)(input, _, metadata))
      // A command's outcome other than acceptance is a rejection, its own or a constraint's
      .map(_.bimap(_.asInstanceOf[Rejected[String]], _.events))

  /** Reads the events that any of `items` selects through `read`, which gives them as they are stored, revealed and
    * decoded with the metadata `schema`, as `evaluate` runs it. A tag whose value no store holds is a
    * [[Defect.Untaggable]].
    */
  private def reading[M](
      schema: Metadata[M],
      read: Query => Stream[F, StoredEvent],
      evaluate: Interpreter.Evaluation[F]
  )(
      items: NonEmptyList[QueryItem]
  ): F[List[Event[Any, M]]] =
    items.traverse_(_.tags.toList.traverse_(Store.taggable)).liftTo[F] *> read(Query.Items(items)).chunks
      .evalMap(reveal)
      .unchunks
      .evalMap(event => evaluate(() => Store.decode(model.events, schema)(event)).flatMap(_.liftTo[F]))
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
    run(command, Store.thrown[F])(input, supplied, metadata)

  /** Executes `command` with the `supplied` values pinned, running what it declares through `evaluate`. */
  private def run[I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[?, I, Rep, S, E, Rej, Sup, M],
      evaluate: Interpreter.Evaluation[F]
  )(input: I, supplied: Sup, metadata: M): F[Either[Rej | EventModel.Refusals[X, E], Accepted[Rep, M]]] =
    type Ended = Either[Rej | EventModel.Refusals[X, E], Accepted[Rep, M]]

    /** Decides on what `read` reads up to `head`, and commits what it emits through `commit`: what the command ends in,
      * or a conflict if `commit` finds that something it decided on changed.
      */
    def attempt(head: Position, read: Query => Stream[F, StoredEvent])(
        commit: (NonEmptyList[NewEvent], Option[AppendCondition]) => F[Either[Backend.Conflict, Commits.Appended]]
    ): F[Either[Backend.Conflict, Ended]] =
      for
        decided <-
          Interpreter.execute(model)(command)(input, supplied, metadata)(
            reading(command.metadata, read, evaluate)
          )(evaluate)
        result <- decided match
          case Left(rejection)                                => F.pure(Right(Left(rejection)))
          case Right(Interpreter.Decision(accept, condition)) =>
            NonEmptyList.fromList(accept.events) match
              // Nothing to append, so nothing to guard: the command is decided at the head it read
              case None          => F.pure(Right(Right(Accepted(accept.reply, Nil, head)(rows = Map.empty))))
              case Some(emitted) =>
                append(command.metadata, metadata, accept.reply, emitted)(
                  commit(_, condition.map(AppendCondition(_, head)))
                ).map(_.map(Right(_)))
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
    * their personal values and appends them through `commit`, returning the command that emitted them as accepted with
    * `reply`: with their envelopes, whose data and metadata are as every read of them answers, and the rows that the
    * append folded them into.
    */
  private def append[Rep, M](
      schema: Metadata[M],
      metadata: M,
      reply: Rep,
      events: NonEmptyList[Emitted[String]]
  )(
      commit: NonEmptyList[NewEvent] => F[Either[Backend.Conflict, Commits.Appended]]
  ): F[Either[Backend.Conflict, Accepted[Rep, M]]] =
    events
      .traverse(stamp(schema, metadata, _))
      .flatMap: stamped =>
        seal(stamped.map(_.event))
          .flatMap(commit)
          .map:
            _.map: appended =>
              val envelopes = stamped.zip(appended.positions).map((stamped, position) => stamped.at(position))
              Accepted(reply, envelopes.toList, appended.positions.last)(appended.rows)

  /** `event` as it is appended with `metadata`: stamped with a new id and the time it is recorded, which is now. */
  private def stamp[M](schema: Metadata[M], metadata: M, event: Emitted[String]): F[Store.Stamped[M]] =
    (ids.next, now).flatMapN((id, recorded) => Store.stamp(schema, metadata, event, id, recorded).liftTo[F])

  /** The values the runtime supplies to `command`, minted once per execution so every retry decides with the same. A
    * command that an automation or a job issues is supplied `fresh` values `derived` by their names from what it is
    * issued for, so the event or the row handled again mints the same.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def supply[Sup <: AnyNamedTuple](
      command: Command[?, ?, ?, ?, ?, ?, Sup, ?],
      derived: Option[String => UUID] = None
  ): F[Sup] =
    command.supplies
      .traverse[F, Any]:
        case (_, _: Supply.Now)             => now.widen
        case (name, fresh: Supply.Fresh[?]) =>
          derived
            .fold(ids.next)(derived => F.pure(derived(name)))
            .flatMap: id =>
              JsonTextDecoder
                .decode(fresh.schema, id.toString)
                .fold(violations => F.raiseError(Defect.Unsuppliable(name, violations.toString)), F.pure)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])

object Store:
  /** Raises what a declaration's own work throws as it is. `flatMap` alone may turn it into something that `F` can't
    * handle, such as a defect of ZIO's.
    */
  private def thrown[F[_]](using F: Async[F]): Interpreter.Evaluation[F] =
    [Y] => (value: () => Y) => F.catchNonFatal(value())

  /** Raises what a declaration's own work throws as [[io.taig.grimm.Unreactable]], as it was the automation or the job
    * `name` that needed it for the event at `position`, a job's being the last one in the row it took.
    */
  private def unreactable[F[_]](name: String, position: Position)(using F: Async[F]): Interpreter.Evaluation[F] =
    [Y] => (value: () => Y) => F.catchNonFatal(value()).adaptError(Unreactable(name, position)(_))

  /** `answer`, a port's, which raises an error however it fails to answer. An effect may also die of what it didn't
    * expect, as ZIO's do, or cancel itself, which only shows in a fiber of its own.
    *
    * Canceling this cancels the answer, but doesn't wait until that ended, as it may take as long as it likes (ADR
    * 0070).
    */
  private def contained[F[_], A](answer: F[A])(using F: Async[F]): F[A] =
    F.uncancelable: poll =>
      F.start(answer)
        .flatMap(answering => F.onCancel(poll(answering.join), F.start(answering.cancel).void))
        .flatMap(_.embed(F.raiseError(CancellationException("The port's handler canceled itself"))))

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
  private[store] def upcast[A, M](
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
  private[grimm] def readModels[M](model: EventModel[?, ?, ?, ?, ?, ?, ?, M]): List[Backend.ReadModel] =
    model.readModels.map(backend(model.events, model.events.metadata, _))

  private def backend[N <: String, S, K, D <: Delivery, M](
      events: Events[?, ?],
      metadata: Metadata[M],
      readModel: ReadModel[N, S, K, D, M]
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
              .catchNonFatal(Comparison.write(columns, row.value))
              .leftMap(error => Backend.Unstepped(s"A column failed: $error", Some(error)))
              .flatMap(_.leftMap(reason => Backend.Unstepped(s"A column failed: $reason")))
          yield Backend.Stepped(row.value, row.json, written)
    )

  /** `row` of `readModel` with its key and state decoded, or a [[Defect.UndecodableRow]]. */
  private[store] def decoded[K, S](
      readModel: ReadModel[?, S, K, ?, ?],
      row: Backend.Row
  ): Either[Defect.UndecodableRow, Lookup.Row[K, S]] =
    (Store.key(readModel, row.key), Store.state(readModel, row)).mapN((key, state) => (key = key, state = state))

  /** The key that a row of `readModel` has as `printed`, or a [[Defect.UndecodableRow]]. */
  private def key[K](
      readModel: ReadModel[?, ?, K, ?, ?],
      printed: List[String]
  ): Either[Defect.UndecodableRow, K] =
    readModel.projection.key(printed).leftMap(Defect.UndecodableRow(readModel.id, printed, _))

  /** The state of `row` of `readModel`, or a [[Defect.UndecodableRow]]. */
  private def state[S](
      readModel: ReadModel[?, S, ?, ?, ?],
      row: Backend.Row
  ): Either[Defect.UndecodableRow, S] =
    Store.row(readModel, row.state).leftMap(Defect.UndecodableRow(readModel.id, row.key, _))

  /** The state a row of `readModel` holds as `state`, read through the read model's state schema. */
  private def row[S](readModel: ReadModel[?, S, ?, ?, ?], state: io.circe.Json): Either[String, S] =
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
    *   how long a wait pauses before it looks at the store again: [[Store.await]], [[Store.awaitErasure]] and
    *   [[Prepared.open]] while it waits for the version before. Nothing else does: a runner looks once something was
    *   appended, however long this is (ADR 0067)
    * @param standby
    *   how long a node that runs the runners waits before it asks for the runner lock again while another node holds
    *   it, and so how long nobody runs them at most once that one is gone
    * @param backoff
    *   how long a failing runner waits before it tries again: a read model's or the erasure runner at the event it
    *   fails at, and any runner while the store fails
    * @param timeout
    *   how long [[Store.await]] waits before it gives up as a [[Timeout]]
    * @param handover
    *   how long [[Prepared.open]] waits for every store of the application version that holds the store to close,
    *   before it takes the store over anyway, or migrates Grimm's own tables if it has to
    * @param automations
    *   the settings of the automations, by name: one not named here has the defaults of [[Settings.Automation]]
    * @param jobs
    *   the settings of the jobs, by name: one not named here has the defaults of [[Settings.Job]]
    */
  final case class Settings(
      retries: Int = 3,
      batch: Int = 1000,
      poll: FiniteDuration = 250.milliseconds,
      standby: FiniteDuration = 5.seconds,
      backoff: Settings.Doubling = Settings.Doubling(),
      timeout: FiniteDuration = 10.seconds,
      handover: FiniteDuration = 1.minute,
      automations: Map[String, Settings.Automation] = Map.empty,
      jobs: Map[String, Settings.Job] = Map.empty
  ):
    /** The settings of the automation named `name`: its own, or the defaults. */
    def automation(name: String): Settings.Automation = automations.getOrElse(name, Settings.Automation())

    /** The settings of the job named `name`: its own, or the defaults. */
    def job(name: String): Settings.Job = jobs.getOrElse(name, Settings.Job())

  object Settings:
    /** Every setting at its default: three retries, batches of a thousand events, waits of ten seconds that look four
      * times a second, asking for the runner lock every five seconds, a backoff from a second up to a minute, and a
      * handover of a minute.
      */
    val default: Settings = Settings()

    /** How the runners run the automation named by its key in [[Settings.automations]].
      *
      * @param concurrency
      *   how many events it handles at once, one by default, those that it tries again included. It takes the events
      *   that trigger it in the order they were appended. Even with one at a time, a later event is handled before an
      *   earlier one that failed (ADR 0065)
      * @param enabled
      *   whether it runs at all. Switched off, it stays registered and keeps its checkpoint and what it set aside, so
      *   once it is switched on again it handles every event that triggered it meanwhile
      * @param pauses
      *   how long it waits at least before it tries an event again that failed: a second after the first failure, and
      *   twice as long after each next one, up to an hour. An automation that declares a time after which it gives up
      *   tries an event once more right as that is over, even if the pause would last longer
      */
    final case class Automation(
        concurrency: Int = 1,
        enabled: Boolean = true,
        pauses: Doubling = Doubling(initial = 1.second, limit = 1.hour)
    )

    /** How the runners run the job named by its key in [[Settings.jobs]].
      *
      * @param concurrency
      *   how many rows it works on at once, one by default, and never on one row twice. It starts them from the most
      *   urgent one on
      * @param enabled
      *   whether it runs at all. Switched off, it takes no row, and keeps what it knows of those that failed. Once it
      *   is switched on again, it goes on with what is open by then
      * @param pauses
      *   how long it waits at least before it tries a row again that failed: a second after the first failure, and
      *   twice as long after each next one, up to an hour. After the last attempt that the job declares, it gives the
      *   row up without a pause, and if that fails, again after the longest one each time. A row that an event changed
      *   meanwhile doesn't wait
      */
    final case class Job(
        concurrency: Int = 1,
        enabled: Boolean = true,
        pauses: Doubling = Doubling(initial = 1.second, limit = 1.hour)
    )

    /** What failed is tried again after `initial`, and after twice as long each next time, but never longer than
      * `limit`: how a runner backs off, and how the pauses of an event or a row grow. That alone never ends: only an
      * automation that declares a time gives up, and a job after the attempts it declares.
      */
    final case class Doubling(initial: FiniteDuration = 1.second, limit: FiniteDuration = 1.minute):
      /** How long to wait after the `failures`th failure, counting from 1. */
      def after(failures: Int): FiniteDuration =
        Iterator.iterate(initial.min(limit))(wait => (wait * 2).min(limit)).drop((failures - 1).max(0).min(64)).next()

  /** The store of `model`, prepared and opened in one go: what [[prepare]] does, and then [[Prepared.open]].
    *
    * If another application version holds the store, this waits until every store of it is closed. A deploy that stops
    * the nodes of that version only once this node serves lets it wait for all of [[Settings.handover]], and has them
    * refused then. It opens the store in two steps, and reports that it is healthy in between, or sets it to zero. The
    * read models are built before that wait, unless Grimm's own tables have to be migrated: then both come after it.
    */
  def apply[F[_]](using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      backend: Backend.Factory[F],
      settings: Settings = Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Store[F, X]] = prepare[F](using F)[X](model, backend, settings, signals).evalMap(_.open)

  /** Makes the store of `model` ready to open, over the key store and the backend `backend` builds, the backend opened
    * for the model's read models, which the store folds with the reveal pass over those keys. It does everything that
    * the application version that holds the store needn't notice, so the application can report that it is healthy,
    * have the nodes of that version stopped, and then open the store by [[Prepared.open]] (ADR 0058).
    *
    * Refuses an event model that [[EventModel#validate]] finds violations in, a read model with two parts that would
    * write one column in two ways, as a [[Defect.Conflicting]], one that ranges over or orders by values that aren't
    * scalars, as a [[Defect.Unorderable]], or read models whose columns, tables, views or indexes can't be named apart,
    * as a [[Defect.Unnameable]], and settings that give an automation or a job a concurrency window of nothing, as a
    * [[Defect.Windowless]], all before it acquires the backend. Then:
    *
    *   - If this application version holds the store already, there is nothing to prepare.
    *   - If another version holds it, or none does yet, it builds the read models of this one beside whatever runs,
    *     which goes on (ADR 0057). One node at a time builds. If another node of this version does, this one only
    *     refuses what it would refuse before it builds, and is prepared without waiting for it. If a node of yet
    *     another version does, this one reports a [[Signal.Startup.Blocked]], waits until that one took the store over,
    *     was released or is gone, and then builds beside whichever version holds the store.
    *   - If Grimm's own tables are those of an older release, whatever runs may still use them. So it leaves the store
    *     as it is, reports a [[Signal.Startup.Postponed]], and is prepared at once. It is [[Prepared.open]] that
    *     migrates them and builds then (ADR 0059). A new store has no tables, so they are created here, and it is built
    *     like any other.
    *
    * What the build does:
    *
    *   1. refuses to start if an event type of which the store holds an event declares other tags than were recorded
    *      for it last, as a [[Defect.Retagged]]
    *   1. refuses to start if a declared read model's current version has another fingerprint, as a
    *      [[Defect.Unversioned]]
    *   1. drops every version that isn't current, as a start left it that failed, and refuses to start if the
    *      application's own objects depend on what it is going to replace, as a [[Defect.InUse]]
    *   1. builds each declared version that isn't current from the start, with its indexes, reporting each batch as a
    *      [[Signal.Startup.BuildProgress]]
    *
    * If anything of it fails, or if the resource is released without the store having been opened, what was built is
    * dropped, and the version that holds the store never noticed.
    *
    * One application version holds a store at a time (ADR 0056): what the model declares of the store's contents, but
    * for commands, constraints and what automations and jobs do.
    *
    * `signals` receives everything the store reports: what preparing and opening it reports, and later each time a
    * command decides again, what its runners report (ADR 0025), and that another application version took the store
    * over. It is called inline, and anything it raises is ignored.
    */
  def prepare[F[_]](using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      backend: Backend.Factory[F],
      settings: Settings = Settings.default,
      signals: Signal => F[Unit] = Signal.ignore[F]
  ): Resource[F, Prepared[F, X]] =
    NonEmptyList.fromList(model.validate) match
      case Some(violations) => Resource.raiseError[F, Prepared[F, X], Throwable](Defect.InvalidModel(violations))
      case None             =>
        val declared = readModels(model)
        model.readModels
          .collectFirstSome(Columns.conflict)
          .orElse(model.readModels.collectFirstSome(Columns.unorderable))
          .orElse(Names.refusal(declared))
          .orElse(windowless(model, settings)) match
          case Some(refused) => Resource.raiseError[F, Prepared[F, X], Throwable](refused)
          case None          => prepare(model, backend, declared, settings, signals)

  /** The first automation or job of `model` whose settings give it a concurrency window of less than one. */
  private def windowless(model: EventModel[?, ?, ?, ?, ?, ?, ?, ?], settings: Settings): Option[Defect.Windowless] =
    val automations =
      model.automations.map(automation =>
        RunnerId.Automation(automation.name) -> settings.automation(automation.name).concurrency
      )
    val jobs = model.jobs.map(job => RunnerId.Job(job.name) -> settings.job(job.name).concurrency)
    (automations ++ jobs).collectFirst:
      case (runner, concurrency) if concurrency < 1 => Defect.Windowless(runner, concurrency)

  private def prepare[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]](
      model: X,
      backend: Backend.Factory[F],
      declared: List[Backend.ReadModel],
      settings: Settings,
      signals: Signal => F[Unit]
  )(using F: Async[F]): Resource[F, Prepared[F, X]] =
    // Anything the handler raises, even before it returns an effect, is ignored
    val signal: Signal => F[Unit] = signal => F.defer(signals(signal)).voidError
    for
      random <- Resource.eval(SecureRandom.javaSecuritySecureRandom[F])
      (keys, unchecked, version, node) <- Patience.releasing:
        for
          keys <- backend.keys
          unchecked <- backend.open(declared)
          version = Fingerprint.application(model, unchecked.format)
          id <- Resource.eval(Ids(random).next)
          node <- unchecked.node(id, version)
        yield (keys, unchecked, version, node)
      // The reveal pass over the store's keys, which every read of events goes through before it decodes them
      reveal = Encryption.reveal(keys)
      // What this built and nobody opened is dropped, which is never left behind: another node may build by then
      takeover <- Takeover.prepare(unchecked, node, model, declared, reveal, settings, signal, version)
    yield Prepared:
      for
        tenure <- takeover.open
        // Only what goes through this one is refused once another application version holds the store
        opened <- Tenured(unchecked, tenure, signal)
        // What the store commits to its backend, folding the read models it keeps with its reveal pass
        commits = Commits(opened, declared, reveal)
      yield new Store(
        model,
        opened,
        node,
        tenure.number,
        declared,
        keys,
        reveal,
        commits,
        settings,
        signal,
        random
      )

  /** Proof that a read model delivered by `D` is caught up after the append, so a caller can await it. */
  @implicitNotFound(
    "${D} is in the same commit as the append, so it holds every write already: only async can be awaited"
  )
  sealed trait Awaits[D]

  object Awaits:
    given Awaits[Delivery.Async.type] = new Awaits[Delivery.Async.type] {}

  /** Proof that a read model delivered by `D` is folded inside the append, so a command leaves its rows behind. */
  @implicitNotFound(
    "${D} is folded after the append, so no command leaves a row of it behind: await its position, and then get the row"
  )
  sealed trait LeavesRows[D]

  object LeavesRows:
    given LeavesRows[Delivery.Inline.type] = new LeavesRows[Delivery.Inline.type] {}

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
      case ReadModel[N, S, K, ?, ?] *: ? => true
      case ? *: t                        => Has[t, N, S, K]
      case EmptyTuple                    => false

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

    /** Fails to compile unless the values `Vs`, named `Ns`, hold a handler in `F` for every port of `Ps`, which holds
      * one per automation that calls a port. The proofs are summoned at once, because this is expanded where the ports
      * are given: an inline method that calls itself once per port would run into the compiler's limit of 32 successive
      * inlines there.
      */
    private inline def bound[Ps <: Tuple, Ns <: Tuple, Vs <: Tuple, F[_]]: Unit =
      // Only their existence is the proof
      val _ = summonAll[Tuple.Map[Ps, [P] =>> Binding[P, Ns, Vs, F]]]

    /** The proof that the values `Vs`, named `Ns`, hold a handler in `F` for the port `P`. */
    type Binding[P, Ns <: Tuple, Vs <: Tuple, F[_]] = P match
      case Port[n, q, r] => Binds[n, Handler[Ns, Vs, n], q => F[r]]

    /** Proof that `H`, the value named after the port `N`, is of the type `T` of a handler of its requests. */
    @implicitNotFound(
      "The port ${N} isn't bound: name a handler of its requests among the ports, as (Name = handler)"
    )
    sealed trait Binds[N, H, T]

    object Binds:
      given [N, H, T] => (H <:< T) => Binds[N, H, T] = new Binds[N, H, T] {}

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

  /** Proof that `R` is one of the read models of the event model `X`, whether that one is an object or a value. */
  @implicitNotFound("${R} isn't a read model of the event model ${X}")
  sealed trait Reads[X, R]

  object Reads:
    given [X, R] => (R <:< Tuple.Union[Tuple.Map[EventModel.ReadModels[X], ReadModel.Base]]) => Reads[X, R] =
      new Reads[X, R] {}
