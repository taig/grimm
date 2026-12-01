package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Resource
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Conflict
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
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.ReadModel
import io.taig.grimm.Recorded
import io.taig.grimm.Rejected
import io.taig.grimm.Supply
import io.taig.otter.JsonCirce
import io.taig.otter.codec.JsonTextDecoder

import java.time.Instant
import java.util.UUID
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound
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
    settings: Store.Settings,
    signal: Signal => F[Unit],
    random: SecureRandom[F]
)(using F: Async[F]):
  private val ids: Ids[F] = Ids(random)

  /** The reveal pass over this store's keys, which every read of events goes through before it decodes them. */
  private val reveal: Backend.Reveal[F] = Encryption.reveal(keys)

  /** The erasure runner over this store's keys and the read models it keeps. */
  private val erasure: ErasureRunner[F] = ErasureRunner(backend, keys, model.erasing, readModels)

  /** `events` with their personal values encrypted, as every append stores them. */
  private def seal(events: NonEmptyList[NewEvent]): F[NonEmptyList[NewEvent]] = Encryption.seal(keys, random)(events)

  /** Executes `command` with `input` and the caller's `metadata`: reads the command's decision model up to the head,
    * decides, guards the event model's constraints at the same head, and appends on the condition that nothing it or
    * the guard read changed since. On a conflict it reports a [[Signal.Command.Retried]], then reads and decides again,
    * with the same supplied values, up to [[Store.Settings.retries]] times.
    *
    * Compiles only for a command of this store's event model. Rejections, the rejections of the constraints that guard
    * the command and conflicts are values; only infrastructure failures and [[Defect]]s are raised in `F`.
    */
  def execute[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[N, I, Rep, S, E, Rej, Sup, M]
  )(using
      Store.Executes[X, Command[N, I, Rep, S, E, Rej, Sup, M]]
  )(input: I, metadata: M): F[Either[Rej | EventModel.Refusals[X, E] | Conflict, Accepted[Rep, M]]] =
    supply(command).flatMap(run(command)(input, _, metadata))

  /** The state of `readModel`'s row for `key`, a value of the tag type its projection is kept by: the projection's
    * initial state if no event was folded into it. An inline read model reflects every command that returned before.
    *
    * Compiles only for a read model of this store's event model. A row that doesn't decode is a [[Defect]].
    */
  def get[N <: String, S, K, D <: Delivery, M, L <: AnyNamedTuple](readModel: ReadModel[N, S, K, D, M, L], key: K)(using
      Store.Reads[X, ReadModel[N, S, K, D, M, L]]
  ): F[S] = fetch(readModel, readModel.projection.printed(key))

  /** The state of the one row of `readModel`, whose projection is global. */
  def get[N <: String, S, D <: Delivery, M, L <: AnyNamedTuple](readModel: ReadModel[N, S, Unit, D, M, L])(using
      Store.Reads[X, ReadModel[N, S, Unit, D, M, L]]
  ): F[S] = get(readModel, ())

  /** The rows of `lookup`'s read model that it matches with `arguments`, one per filter: the value itself for one
    * filter, a tuple of them for several, `()` for none. A `single` lookup answers with the one row it matches, if any,
    * and two rows are a [[Defect.Ambiguous]]. A `list` answers with every row it matches, in the lookup's order. An
    * inline read model reflects every command that returned before.
    *
    * Compiles only for a lookup of a read model of this store's event model. A row that doesn't decode is a [[Defect]],
    * and so is a date-time argument before the year 1 or after 9999, a [[Defect.Incomparable]].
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
    * rows a [[Defect.ForeignCursor]], and a date-time argument before the year 1 or after 9999 a
    * [[Defect.Incomparable]].
    */
  def lookup[N <: String, K, S, A](lookup: Lookup[N, K, S, A, Paged])(using
      Store.Looks[X, N, S, K]
  )(arguments: A, page: Page): F[Paged[Lookup.Row[K, S]]] =
    this.page(lookup, Columns.arguments(lookup, arguments), page)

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
    val ordering = lookup.ordering.map(ordering => ordering -> Columns.holds(ordering))
    F.raiseWhen(page.size < 1)(Defect.Unpageable(page.size)) *>
      page.after
        .traverse(Columns.after(lookup, _))
        .liftTo[F](Defect.ForeignCursor(lookup.readModel.id, lookup.name))
        .flatMap: after =>
          // One more row than the page holds tells whether another page follows
          found(lookup, arguments, after, limit = Some(page.size + 1)).flatMap: found =>
            val (rows, rest) = found.splitAt(page.size)
            Option
              .when(rest.nonEmpty)(rows.lastOption)
              .flatten
              .traverse: (row, decoded) =>
                ordering
                  .flatTraverse((ordering, holds) => Columns.cursor(ordering, holds, decoded.state))
                  .map(Cursor(_, row.key))
                  .leftMap(Defect.UndecodableRow(lookup.readModel.id, row.key, _))
                  .liftTo[F]
              .map(Paged(rows.map(_._2), _))

  /** The rows `lookup` matches, each as the backend answered it and decoded. */
  private def found[K, S](
      lookup: Lookup[?, K, S, ?, ?],
      arguments: List[io.circe.Json],
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[(Backend.Row, Lookup.Row[K, S])]] =
    val readModel = lookup.readModel
    Columns
      .comparable(lookup, arguments)
      .leftMap(Defect.Incomparable(readModel.id, lookup.name, _))
      .liftTo[F]
      .flatMap(backend.lookup(readModel.id, lookup.name, _, after, limit))
      .flatMap(_.traverse(row => F.fromEither(Store.decoded(readModel, row)).tupleLeft(row)))

  /** The state of `readModel`'s row for the printed `key`, as a scenario names it. */
  private[grimm] def fetch[S](readModel: ReadModel[?, S, ?, ?, ?, ?], key: List[String]): F[S] =
    backend
      .get(readModel.id, key)
      .flatMap:
        case None        => F.pure(readModel.projection.initial)
        case Some(state) =>
          F.fromEither(Store.row(readModel, state).leftMap(Defect.UndecodableRow(readModel.id, key, _)))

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
    passing(backend.checkpoint(readModel.id), position)

  /** Waits until the erasure runner passed `position`, such as an [[Accepted]] erasure command's, so that every subject
    * an erasure event up to there names is erased: its key is destroyed, and every read model row that held its values
    * holds them shredded. Gives up as a [[Timeout]] after [[Store.Settings.timeout]]. It looks at the runner's
    * checkpoint every [[Store.Settings.poll]], so it ends on any position, and on any node, whichever runs the runners.
    */
  def awaitErasure(position: Position): F[Either[Timeout, Unit]] =
    passing(backend.erasure.map(_.map(_.checkpoint)), position)

  /** Waits until `checkpoint` is at or past `position`, looking every [[Store.Settings.poll]], or gives up as a
    * [[Timeout]] after [[Store.Settings.timeout]].
    */
  private def passing(checkpoint: F[Option[Position]], position: Position): F[Either[Timeout, Unit]] =
    def passed: F[Unit] =
      checkpoint.flatMap(checkpoint =>
        if checkpoint.exists(_ >= position) then F.unit else F.sleep(settings.poll) *> passed
      )
    F.race(F.sleep(settings.timeout), passed).map(_.leftMap(_ => Timeout(settings.timeout)))

  /** Runs the store's runners while the resource is in use: one loop per async read model, which catches it up from its
    * checkpoint whenever events came after it, the erasure runner, which erases the subjects that erasure events name,
    * and one per automation, which [[step]]s through the events that trigger it, each looking every
    * [[Store.Settings.poll]] once it is at the head. They run on one node at a time, the one that holds the store's
    * runner lock. Every other node that runs them stands by, and takes the lock once its holder releases it, which it
    * does when its resource is released, or lets its lease expire.
    *
    * A runner that fails, such as on a fold that throws or a rejection an automation doesn't drop, records the failure
    * where every node sees it and tries again after its backoff, for good, never skipping the event it fails at. The
    * other runners go on.
    *
    * Reports taking and losing the runner lock, a runner backing off and resuming to the store's signal handler, as
    * [[Signal.Runner]]s, and what the automations drop and skip, as [[Signal.Automation]]s.
    */
  def runners: Resource[F, Unit] =
    Resource
      .eval(ids.next)
      .flatMap: node =>
        Resource
          .make(
            F.start(
              Runners.run(backend, asynchronous, erasure, model.automations.map(looping), settings, node, now, signal)
            )
          ): fiber =>
            fiber.cancel *> backend.releaseRunnerLock(node).voidError
          .void

  /** What the store's runners are doing, read from the backend, so every node answers alike, whichever runs them: the
    * head, the node that holds the runner lock, the runner of each async read model, then of each automation, in the
    * order the event model declares them, and the erasure runner last. A runner's oldest pending event is the first one
    * after its checkpoint. Who holds the runner lock and how long that event has waited since it was recorded are both
    * judged at one time, read from this node's clock.
    */
  def status: F[Status] =
    for
      // The registries before the head, so that no checkpoint is past it
      versions <- backend.versions.map(_.map(version => version.id -> version).toMap)
      registered <- backend.erasure
      registrations <- backend.automations.map(_.map(registration => registration.name -> registration).toMap)
      head <- backend.head
      asked <- now
      runnerLock <- backend.runnerLockHolder(asked)
      runners <- asynchronous.traverse: readModel =>
        versions
          .get(readModel.id)
          .liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered"))
          .flatMap(version =>
            runner(RunnerId.ReadModel(readModel.id), version.checkpoint, version.failure, head, asked)
          )
      automations <- model.automations.traverse: automation =>
        registrations
          .get(automation.name)
          .liftTo[F](IllegalStateException(s"The automation ${automation.name} isn't registered"))
          .flatMap: registration =>
            runner(RunnerId.Automation(automation.name), registration.checkpoint, registration.failure, head, asked)
      erasure <- registered
        .liftTo[F](IllegalStateException("The erasure runner isn't registered"))
        .flatMap(erasure => runner(RunnerId.Erasure, erasure.checkpoint, erasure.failure, head, asked))
    yield Status(head, runnerLock, runners ++ automations :+ erasure)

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

  /** The read models delivered asynchronously, which the runners catch up. */
  private val asynchronous: List[Backend.ReadModel] = readModels.filterNot(_.inline)

  /** The runner of `automation`, which steps through every event that triggers it. It fails at the event it stopped at,
    * the event what the automation declares threw at, with the class of what was thrown, or the event that doesn't
    * decode, and anything else at the checkpoint.
    */
  private def looping(automation: Automation[?, ?, ?, ?, ?, ?, ?, ?]): Runners.Looped[F] =
    Runners.Looped(
      RunnerId.Automation(automation.name),
      stepping(automation).map(_ == Step.Idle),
      {
        case Defect.Undropped(_, position, _) => F.pure(position)
        case Defect.Unreactable(_, position)  => F.pure(position)
        case Defect.Undecodable(position, _)  => F.pure(position)
        case _                                => checkpointOf(automation.name)
      },
      backend.failAutomation(automation.name, _),
      backend.recoverAutomation(automation.name)
    )

  /** Takes one step of `automation`: handles the next event after its checkpoint that triggers it, and moves the
    * checkpoint past it, or moves the checkpoint to the head if no event triggers it. It reads the automation's
    * decision model at the head, unguarded, builds the command's input, or skips the event, and executes the command,
    * whose `fresh` values are derived from the event's id, with the metadata the automation gives it.
    *
    * The append and the checkpoint's move are two steps (ADR 0004): if the step fails between them, the next one
    * handles the same event again. A rejection or a conflict that the automation doesn't drop is a
    * [[Defect.Undropped]], and the checkpoint stays where it was.
    *
    * Compiles only for an automation of this store's event model. The runners take these steps on their own; a test
    * takes them one at a time.
    */
  def step[N <: String, T <: String, A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[N, T, A, S, I, E, Sup, M]
  )(using Store.Reacts[X, Automation[N, T, A, S, I, E, Sup, M]]): F[Step[M]] = stepping(automation)

  private def stepping[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, I, E, Sup, M]
  ): F[Step[M]] =
    react(automation, pinned = None).flatMap:
      case Right(step)               => F.pure(step)
      case Left((position, outcome)) =>
        F.raiseError(Defect.Undropped(automation.name, position, Automation.named(outcome)))

  /** One step of `automation`, with the command's supplied values pinned to `pinned` if there are any, as a scenario
    * does: what it led to, or the position of the event it stopped at and the outcome it doesn't drop.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def react[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, I, E, Sup, M],
      pinned: Option[Sup]
  ): F[Either[(Position, Rejected[String] | Conflict), Step[M]]] =
    val command = automation.command
    val trigger = Query.Items(NonEmptyList.one(automation.trigger))
    for
      head <- backend.head
      checkpoint <- checkpointOf(automation.name)
      next <- backend.read(trigger, checkpoint, head).take(1).chunks.evalMap(reveal).unchunks.compile.last
      result <- next match
        case None =>
          backend.advanceAutomation(automation.name, checkpoint, head).whenA(checkpoint < head).as(Right(Step.Idle))
        case Some(stored) =>
          for
            decoded <- F.fromEither(Store.decode(model.events, command.metadata)(stored))
            // Read through one of the event types that trigger the automation, whose data is `A`
            event = decoded.asInstanceOf[Event[A, M]]
            input <- at(automation, stored.position):
              // Binding the model reads the event's data, which happens before `F` runs
              F.defer(Interpreter.react(automation)(event)(reading(command.metadata, head)))
            outcome <- input match
              case None =>
                signal(Signal.Automation.Skipped(automation.name, stored.position)).as(Right(Step.Skipped))
              case Some(input) =>
                (
                  pinned.fold(supply(command, Some(event.id -> automation.name)))(F.pure),
                  at(automation, stored.position)(F.catchNonFatal(automation.metadata(event)))
                ).tupled
                  .flatMap((supplied, metadata) => run(command)(input, supplied, metadata))
                  .map:
                    case Right(accepted) => Right(Step.Issued(accepted.events))
                    case Left(outcome)   =>
                      // A command's outcome other than acceptance is a rejection, its own or a constraint's, or a
                      // conflict
                      val ended = outcome.asInstanceOf[Rejected[String] | Conflict]
                      if automation.dropping(ended) then Right(Step.Dropped(ended)) else Left(stored.position -> ended)
                  .flatTap:
                    case Right(Step.Dropped(outcome)) =>
                      signal(Signal.Automation.Dropped(automation.name, stored.position, Automation.named(outcome)))
                    case _ => F.unit
            _ <- backend.advanceAutomation(automation.name, checkpoint, stored.position).whenA(outcome.isRight)
          yield outcome
    yield result

  /** `run`, which runs what `automation` declares on the event at `position`, with anything it throws but a defect
    * raised as the event's [[Defect.Unreactable]].
    */
  private def at[X](automation: Automation[?, ?, ?, ?, ?, ?, ?, ?], position: Position)(run: F[X]): F[X] =
    run.adaptError:
      case defect: Defect => defect
      case error          => Defect.Unreactable(automation.name, position)(error)

  /** Registers `automation` again at the head, as a scenario does once its history is appended. */
  private[grimm] def reregister(automation: Automation[?, ?, ?, ?, ?, ?, ?, ?]): F[Unit] =
    backend.unregisterAutomation(automation.name) *> backend.registerAutomation(automation.name)

  /** The checkpoint of the automation named `name`, which acquiring the store registered. */
  private def checkpointOf(name: String): F[Position] =
    backend.automations
      .map(_.find(_.name == name).map(_.checkpoint))
      .flatMap(_.liftTo[F](IllegalStateException(s"The automation $name isn't registered")))

  /** Reads the events that any of `items` selects up to `head`, decoded with the metadata `schema`. */
  private def reading[M](schema: Metadata[M], head: Position)(items: NonEmptyList[QueryItem]): F[List[Event[Any, M]]] =
    backend
      .read(Query.Items(items), after = Position.start, upTo = head)
      .chunks
      .evalMap(reveal)
      .unchunks
      .evalMap(event => F.fromEither(Store.decode(model.events, schema)(event)))
      .compile
      .toList

  /** Runs the erasure runner, then catches every async read model up to the head, as a test does before it observes
    * what the store answers.
    */
  private[grimm] def settle: F[Unit] =
    erasure.settle *> backend.head.flatMap: head =>
      asynchronous.traverse_(Runners.catchUp(backend, _, head, settings.batch, _ => F.unit))

  /** Executes `command` with the `supplied` values pinned, as a scenario does. */
  private[grimm] def run[I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[?, I, Rep, S, E, Rej, Sup, M]
  )(input: I, supplied: Sup, metadata: M): F[Either[Rej | EventModel.Refusals[X, E] | Conflict, Accepted[Rep, M]]] =
    def attempt(number: Int): F[Either[Rej | EventModel.Refusals[X, E] | Conflict, Accepted[Rep, M]]] =
      for
        head <- backend.head
        decided <- Interpreter.execute(model)(command)(input, supplied, metadata)(reading(command.metadata, head))
        result <- decided match
          case Left(rejection)                                => F.pure(Left(rejection))
          case Right(Interpreter.Decision(accept, condition)) =>
            NonEmptyList.fromList(accept.events) match
              // Nothing to append, so nothing to guard: the command is decided at the head it read
              case None          => F.pure(Right(Accepted(accept.reply, Nil, head)))
              case Some(emitted) =>
                append(command.metadata, metadata, emitted, condition.map(AppendCondition(_, head))).flatMap:
                  case Right(envelopes) =>
                    F.pure(Right(Accepted(accept.reply, envelopes.toList, envelopes.last.position)))
                  case Left(Backend.Conflict) =>
                    if number <= settings.retries then
                      signal(Signal.Command.Retried(command.name, number)) *> attempt(number + 1)
                    else F.pure(Left(Conflict(number)))
      yield result

    attempt(number = 1)

  /** Appends `events` of the event model's event set with `metadata`, as one unconditional batch that no decision
    * guards: the history a test starts from. They are encoded, tagged and stamped like every other append.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def seed(metadata: EventModel.Meta[X])(events: Emitted[EventModel.EventTypeNames[X] & String]*): F[Unit] =
    // `model` is the `X` this store was acquired with, whose metadata is `Meta[X]`
    seed(model.events.metadata.asInstanceOf[Metadata[EventModel.Meta[X]]], events.toList.map(_ -> metadata))

  /** Appends `events`, each with its own metadata, as one unconditional batch. */
  private def seed[M](schema: Metadata[M], events: List[(Emitted[String], M)]): F[Unit] =
    // An empty append never reaches the backend
    NonEmptyList
      .fromList(events)
      .traverse_ : batch =>
        batch
          .traverse((event, metadata) => stamp(schema, metadata, event))
          .flatMap(seal)
          .flatMap(backend.append(_, condition = None))

  /** Appends `events` as the releases that wrote them stored them, as one unconditional batch: a scenario's history,
    * possibly at older versions. Each is read through its event type and upcast to the current version only to derive
    * its tags; its data, metadata, version, id and time recorded are stored as they are. Refuses the batch, appending
    * nothing, if one of them doesn't decode against the event model.
    */
  private[grimm] def seed(events: List[Store.Stored]): F[Either[String, Unit]] =
    events
      .traverse: event =>
        model.events
          .find(event.eventType)
          .toRight(s"The event set has no event type ${event.eventType}")
          .flatMap(tagged(_, event))
      .traverse(stored => NonEmptyList.fromList(stored).traverse_(seal(_).flatMap(backend.append(_, condition = None))))

  private def tagged[A](eventType: EventType[?, A, ?], event: Store.Stored): Either[String, NewEvent] =
    Store
      .upcast(eventType, model.events.metadata, event.version, event.data, event.metadata, event.id, event.recorded)
      .map: (data, _) =>
        NewEvent(
          event.id,
          event.eventType,
          event.version,
          eventType.tagsOf(data),
          event.data,
          event.metadata,
          event.recorded
        )

  /** Encodes `events` through their event types, stamps each with an id, the time recorded and `metadata`, encrypts
    * their personal values and appends them on `condition`, returning their envelopes.
    */
  private def append[M](
      schema: Metadata[M],
      metadata: M,
      events: NonEmptyList[Emitted[String]],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Event[Any, M]]]] =
    events
      .traverse(stamp(schema, metadata, _))
      .flatMap: stamped =>
        seal(stamped)
          .flatMap(backend.append(_, condition))
          .map(_.map: positions =>
            events.zip(stamped).zip(positions).map { case ((event, row), position) =>
              Event(row.id, row.eventType, event.data, row.tags, position, row.recorded, metadata)
            })

  private def stamp[M](schema: Metadata[M], metadata: M, event: Emitted[String]): F[NewEvent] =
    (ids.next, now).mapN: (id, recorded) =>
      NewEvent(
        id = id,
        eventType = event.eventType.name,
        version = event.eventType.version,
        tags = event.tags,
        data = JsonCirce.encoder(event.eventType.schema)(event.data),
        metadata = JsonCirce.encoder(schema.schema)(metadata),
        recorded = recorded
      )

  /** The clock's time. `Clock#realTimeInstant` exists on the JVM only. */
  private def now: F[Instant] = F.realTime.map(time => Instant.EPOCH.plusNanos(time.toNanos))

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
      meta <- JsonCirce.decoder(schema.schema).decodeJson(metadata).leftMap(_.getMessage)
      current <- eventType.read(version, Recorded(id, recorded, meta))(decode)
    yield (current, meta)

  /** The read models of `model` as a backend keeps them: each routes an event to every combination of its values of the
    * projection's kept-by tag types, or to the one row of a global projection, and steps a row by decoding the event
    * and the row, folding, and encoding the state again.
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
      readModel.lookups.map(lookup => Backend.Lookup(lookup.name, lookup.filters.map(part), lookup.ordering.map(part))),
      event => projection.keys(event.tags),
      (row, stored, key) =>
        for
          event <- decode(events, metadata)(stored).leftMap(defect => Backend.Unstepped(defect.getMessage))
          typed <- projection.key(key).leftMap(Backend.Unstepped(_))
          state <- row.fold(Right(projection.initial))(
            Store.row(readModel, _).leftMap(f => Backend.Unstepped(s"The row doesn't decode: $f"))
          )
          folded <- Either
            .catchNonFatal(projection.fold(state, event, typed))
            .leftMap(e => Backend.Unstepped(s"The handler failed: $e", Some(e)))
          written <- Either
            .catchNonFatal(Columns.write(columns, folded))
            .leftMap(e => Backend.Unstepped(s"A column failed: $e", Some(e)))
            .flatMap(_.leftMap(reason => Backend.Unstepped(s"A column failed: $reason")))
        yield (JsonCirce.encoder(readModel.schema)(folded), written)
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
    *   how often a command that conflicted reads and decides again: three, so it makes up to four attempts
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
    */
  final case class Settings(
      retries: Int = 3,
      batch: Int = 1000,
      poll: FiniteDuration = 250.milliseconds,
      lease: FiniteDuration = 30.seconds,
      backoff: Settings.Backoff = Settings.Backoff(),
      timeout: FiniteDuration = 10.seconds
  )

  object Settings:
    /** Every setting at its default: three retries, batches of a thousand events, polling four times a second, a lease
      * of half a minute, a backoff from a second up to a minute, and waits of ten seconds.
      */
    val default: Settings = Settings()

    /** A failing runner waits `initial` before its first retry, and twice as long before each next one, but never
      * longer than `limit`. It retries for good: it never skips the event it fails at.
      */
    final case class Backoff(initial: FiniteDuration = 1.second, limit: FiniteDuration = 1.minute):
      /** How long to wait after the `failures`th failure in a row, counting from 1. */
      def after(failures: Int): FiniteDuration =
        Iterator.iterate(initial.min(limit))(wait => (wait * 2).min(limit)).drop((failures - 1).max(0).min(64)).next()

  /** The store of `model` over the key store and the backend `backend` builds, the backend opened for the model's read
    * models with the reveal pass over those keys, ready to serve. Refuses an event model that [[EventModel#validate]]
    * finds violations in, a read model with two parts that would write one column in two ways, as a
    * [[Defect.Conflicting]], one that ranges over or orders by values that aren't scalars, as a [[Defect.Unorderable]],
    * or read models whose columns, tables, views or indexes can't be named apart, as a [[Defect.Unnameable]], all
    * before it acquires the backend. Then:
    *
    *   1. refuses to start if a declared read model's stored version has another fingerprint, as a
    *      [[Defect.Unversioned]]
    *   1. reports every stored version of a read model that isn't declared, as a [[Signal.Startup.Undeclared]], and
    *      keeps it
    *   1. builds each declared version that isn't stored from the start, and catches the stored ones up to the head,
    *      reporting each batch of a version that isn't current yet as a [[Signal.Startup.BuildProgress]]
    *   1. makes each declared version current and drops the version it replaces, reporting each one that wasn't current
    *      as a [[Signal.Startup.Built]]
    *   1. registers the erasure runner for the event model's erasure event types, from the start if they changed
    *   1. registers every declared automation that isn't registered at the head, so it ignores what came before, keeps
    *      the checkpoint of one that is, whatever changed in its declaration, and deletes the registration of every
    *      automation that isn't declared, so one added again later starts at the head
    *
    * One code version writes to a store at a time (ADR 0010): nodes of the old code are stopped before this runs.
    * `signals` receives everything the store reports: what acquiring reports, and later a command's retried conflicts
    * and what its runners report (ADR 0025). It is called inline, and anything it raises is ignored.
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
          .orElse(Names.refusal(declared)) match
          case Some(refused) => Resource.raiseError[F, Store[F, X], Throwable](refused)
          case None          => serve(model, backend, declared, settings, signals)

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
      opened <- backend.open(declared, Encryption.reveal(keys))
      _ <- Resource.eval(acquire(opened, declared, settings, signal))
      _ <- Resource.eval(opened.registerErasure(model.erasing.keySet))
      _ <- Resource.eval(register(opened, model.automations.map(_.name)))
    yield new Store(model, opened, declared, keys, settings, signal, random)

  /** Registers every automation named in `declared` that isn't registered at the head, and deletes the registrations of
    * the automations that aren't declared, so one added again later starts at the head.
    */
  private def register[F[_]](backend: Backend[F], declared: List[String])(using F: Async[F]): F[Unit] =
    backend.automations.flatMap: registered =>
      registered.map(_.name).filterNot(declared.contains).traverse_(backend.unregisterAutomation) *>
        declared.traverse_(backend.registerAutomation)

  /** Brings the `declared` read models' versions to the head and makes them current, all before the store serves. */
  private def acquire[F[_]](
      backend: Backend[F],
      declared: List[Backend.ReadModel],
      settings: Settings,
      signal: Signal => F[Unit]
  )(using
      F: Async[F]
  ): F[Unit] =
    for
      stored <- backend.versions.map(_.map(version => version.id -> version).toMap)
      changed = declared.filter(readModel => stored.get(readModel.id).exists(_.fingerprint != readModel.fingerprint))
      _ <- NonEmptyList.fromList(changed.map(_.id)).traverse_(ids => F.raiseError(Defect.Unversioned(ids)))
      _ <- stored.keys.toList
        .filterNot(id => declared.exists(_.id.name == id.name))
        .traverse_(id => signal(Signal.Startup.Undeclared(id)))
      head <- backend.head
      current = (readModel: Backend.ReadModel) => stored.get(readModel.id).exists(_.current)
      _ <- declared.traverse_ : readModel =>
        val progress = (reached: Position) =>
          signal(Signal.Startup.BuildProgress(readModel.id, reached, head)).unlessA(current(readModel))
        backend.register(readModel).unlessA(stored.contains(readModel.id)) *>
          Runners.catchUp(backend, readModel, head, settings.batch, progress)
      // Only once every version is built, so a failing build replaces nothing. A failing replacement leaves the read
      // models replaced before it current: each one's replacement is atomic, acquire as a whole isn't
      _ <- declared.traverse_ : readModel =>
        backend.replace(readModel) *> signal(Signal.Startup.Built(readModel.id)).unlessA(current(readModel))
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

  /** Proof that `C` is one of the commands of the event model `X`. */
  @implicitNotFound("${C} isn't a command of the event model ${X}")
  sealed trait Executes[X, C]

  object Executes:
    given [X, C] => (C <:< Tuple.Union[EventModel.Commands[X]]) => Executes[X, C] = new Executes[X, C] {}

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
