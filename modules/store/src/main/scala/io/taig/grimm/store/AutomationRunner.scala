package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.DateTime
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction
import io.taig.grimm.Unreactable

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The runner of `automation`: it takes the events that trigger it, in their order, and has each one handled.
  *
  * Taking an event moves the checkpoint past it and writes an entry that it was started, in one transaction. Once it is
  * handled, its entry goes. So the checkpoint says which events were taken, and the entries which of those are still
  * open: what runs, what was cut off as the process died, and what failed. An event that failed is set aside. Its entry
  * says how often it failed and when it is due again, and the automation goes on with the next one (ADR 0065). Once it
  * fails after the time for which the automation tries an event, it is given up, and its entry goes.
  *
  * Only an event that failed is set aside. If the store failed, nothing is known of the event, so its entry stays as it
  * was, and whoever runs the automation hears of it.
  *
  * If the port asks to be left alone, the event didn't fail either. The runner pauses, and starts nothing before that
  * is over. Then the event is due again (ADR 0069).
  *
  * @param handle
  *   handles an event as it is stored, at the head as it is by then. It is given what each call of the port has to go
  *   through, as [[Pausing.attempt]] says
  */
final private[store] class AutomationRunner[F[_], R](
    backend: Backend[F],
    node: UUID,
    automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
    settings: Store.Settings.Automation,
    handle: (StoredEvent, F[Any] => F[Any]) => F[Reaction[Any, R]],
    now: F[Instant],
    signal: Signal => F[Unit]
)(using F: Async[F]):
  import AutomationRunner.*

  val id: RunnerId = RunnerId.Automation(automation.name)

  private val trigger: Query = Query.Items(NonEmptyList.one(automation.trigger))

  /** The automation's registration, which acquiring the store made. */
  private val registration: F[Backend.Registration] = Registry.registration(backend, id)

  /** The automation's checkpoint. */
  val checkpoint: F[Position] = registration.map(_.checkpoint)

  /** What decides over the runner's pauses, for as long as it runs. */
  private val pausing: F[Pausing[F]] = Pausing(backend, id, now, signal)

  /** What the runner tries on this node, for as long as it runs. */
  private val starts: Resource[F, Starts[F]] = Starts(backend, id, node)

  /** What the runner handles at once, which is canceled before [[starts]] takes back what was cut off. */
  private val working: Resource[F, (Starts[F], Window[F, Backend.Entry.Key])] =
    (starts, Window[F, Backend.Entry.Key](settings.concurrency)).tupled

  /** The steps of the runner, each of which starts to handle one event, up to the automation's concurrency at once: the
    * next one that triggers it, or one that is due again, in turns, so neither holds up the other. A step is true if
    * there is nothing to start, or if the runner pauses. Once the resource is released, whatever is still handled was
    * canceled.
    */
  val steps: Resource[F, F[Boolean]] =
    (Resource.eval((Turns[F], pausing).tupled), working).mapN:
      case ((turns, pausing), (starts, window)) =>
        window.step: running =>
          unlessPaused(registration => turns.next(take(starts, registration), again(starts, registration, running)))
            .map(_.toOption.flatten.map(found => found.key -> work(starts, pausing, found).void))

  /** Handles every event that triggers the automation up to the head, and every one that is due, and answers with what
    * it left undone, beside what was left `before`. It tries none of the events again that failed already, however
    * short their pause is, and starts nothing once it met a pause of the runner, so it ends.
    */
  def settle(before: Undone): F[Undone] =
    if before.paused.isDefined then F.pure(before)
    else
      (Resource.eval((Turns[F], pausing).tupled), working).tupled.use:
        case ((turns, pausing), (starts, window)) =>
          Ref
            .of[F, Undone](before)
            .flatMap: undone =>
              val step = window.step: running =>
                undone.get.flatMap: before =>
                  val tried = before.failed.map(failed => Backend.Entry.Key.Event(failed.position)).toSet
                  val found =
                    if before.paused.isDefined then F.pure(Right(None))
                    else
                      unlessPaused(registration =>
                        turns.next(take(starts, registration), again(starts, registration, running ++ tried))
                      )
                  found.flatMap:
                    case Left(paused) => undone.update(_.and(paused)).as(None)
                    case Right(found) =>
                      F.pure:
                        found.map: found =>
                          found.key ->
                            work(starts, pausing, found).flatMap(_.traverse_(left => undone.update(_.and(left))))
              step.iterateUntil(identity) *> window.settled *> undone.get

  /** Handles one event: one that is due again, or otherwise the next one that triggers the automation. None if there is
    * neither, or if the runner pauses. It counts every crash that it finds before that.
    */
  val step: F[Option[Attempted[R]]] =
    (starts, Resource.eval(pausing)).tupled.use: (starts, pausing) =>
      def next: F[Option[Attempted[R]]] =
        unlessPaused(registration =>
          again(starts, registration, besides = Set.empty).orElse(take(starts, registration)).value
        ).flatMap:
          _.toOption.flatten match
            case Some(Found.Crashed(started)) => crash(starts, started) *> next
            case Some(begun: Found.Begun[F])  => attempt(starts, pausing, begun).map(Some(_))
            case None                         => F.pure(None)
      next

  /** What `find` finds to do, given the runner's registration, or that the runner pauses, if it does. */
  private def unlessPaused(
      find: Backend.Registration => F[Option[Found[F]]]
  ): F[Either[Settled.Paused, Option[Found[F]]]] =
    (registration, now).flatMapN: (registration, at) =>
      registration.pause
        .filter(_.lasts(at))
        .map(pause => Settled.Paused(id, pause.until))
        .toLeft(registration)
        .traverse(find)

  /** Takes the next event after the checkpoint of `registration` that triggers the automation. None if there is none up
    * to the head, which the checkpoint is at by then.
    */
  private def take(starts: Starts[F], registration: Backend.Registration): OptionT[F, Found[F]] = OptionT:
    backend.head.flatMap: head =>
      if registration.checkpoint >= head then F.pure(None)
      else
        now
          .flatMap: at =>
            backend.transaction: transaction =>
              def begin(event: StoredEvent): F[Found[F]] =
                starts
                  .take(
                    transaction,
                    Backend.Entry(Backend.Entry.Key.Event(event.position), due = at, failure = None, start = None),
                    registration.active(at)
                  )
                  .map(Found.Begun(_, F.pure(event), registration.pause))
              transaction
                .events(trigger, after = registration.checkpoint, upTo = head, limit = Some(1))
                .map(_.headOption)
                .flatMap: next =>
                  Registry
                    .advance(id, registration, next.fold(head)(_.position))
                    .within(transaction)
                    .flatMap(Option.when(_)(next).traverse(_.traverse(begin)))
          // Something changed the registration, such as another node that moved the checkpoint or a call that began a
          // pause, so this looks again
          .flatMap(_.fold(unlessPaused(take(starts, _).value).map(_.toOption.flatten))(F.pure))

  /** The event that is due for longest, unless it is one of those `besides` or another node may still handle it. None if
    * none is due. If the last try of it crashed, this finds that, and doesn't begin another one.
    */
  private def again(
      starts: Starts[F],
      registration: Backend.Registration,
      besides: Set[Backend.Entry.Key]
  ): OptionT[F, Found[F]] = OptionT:
    (backend.entries(id, limit = Some(besides.size + 1)), now).flatMapN: (entries, at) =>
      entries
        .find(entry => !besides(entry.key))
        .filterNot(_.due.isAfter(at))
        .flatTraverse: entry =>
          starts
            .last(entry)
            .flatMap:
              case Starts.Last.Running          => again(starts, registration, besides + entry.key).value
              case Starts.Last.Crashed(started) => F.pure(Some(Found.Crashed(started)))
              case Starts.Last.Over             =>
                starts
                  .retry(entry, registration.active(at))
                  .flatMap:
                    case Some(started) =>
                      F.pure(Some(Found.Begun(started, read(entry.key), registration.pause)))
                    // Another node got to it first, so this looks again
                    case None => unlessPaused(again(starts, _, besides).value).map(_.toOption.flatten)

  /** The event whose entry has the key `key`, as it is stored. */
  private def read(key: Backend.Entry.Key): F[StoredEvent] =
    val position = positionOf(key)
    backend
      .read(Query.All, after = Position(position.value - 1), upTo = position)
      .compile
      .last
      .flatMap(_.liftTo[F](IllegalStateException(s"There is no event at position ${position.value}")))

  /** Handles the event that was `found`, or counts that its last try crashed. Answers why it is left undone, if it is. */
  private def work(
      starts: Starts[F],
      pausing: Pausing[F],
      found: Found[F]
  ): F[Option[Settled.Failed | Settled.Paused]] = found match
    case begun: Found.Begun[F]  => attempt(starts, pausing, begun).map(_.left)
    case Found.Crashed(started) => crash(starts, started).widen

  /** Handles the event whose try has `begun`, and then deletes its entry, or has the event [[fail]]. If its port asked
    * to be left alone, the runner pauses, and the entry is what it was before, so the event is due once the pause is
    * over. Raises what failed neither the event nor its reaction.
    */
  private def attempt(starts: Starts[F], pausing: Pausing[F], begun: Found.Begun[F]): F[Attempted[R]] =
    val position = positionOf(begun.key)
    pausing
      .attempt(begun.since)(calling => begun.event.flatMap(handle(_, calling)))
      .attempt
      .flatMap: outcome =>
        val refused = outcome match
          case Right(Reaction.Unanswered(_, cause)) => pausing.refused(begun.since, cause)
          case _                                    => F.pure(None)
        refused.flatMap:
          case Some(until) => starts.takeBack(begun.started).as(Attempted(outcome, Some(Settled.Paused(id, until))))
          case None        =>
            outcome.fold(Option(_).filter(blamesEvent), failure(position, _)) match
              case Some(cause) =>
                fail(starts, begun.started, cause, ended = identity)(before = F.unit)
                  .as(Attempted(outcome, Some(failed(begun.started, cause))))
              case None => outcome.liftTo[F] *> done(starts, begun.started).as(Attempted(outcome, left = None))

  /** Counts that the try that was `started` crashed. None if another node got to it first. */
  private def crash(starts: Starts[F], started: Starts.Started): F[Option[Settled.Failed]] =
    val position = positionOf(started.entry.key)
    val node = started.start.node
    val cause = Crashed(automation.name, position, node)
    // Nobody knows when it ended, and it may have been long ago that it did
    fail(starts, started, cause, ended = _ => started.start.at)(
      before = signal(Signal.Automation.Crashed(automation.name, position, node))
    ).map(Option.when(_)(failed(started, cause)))

  /** What failed the event at `position`, if `reaction` to it says that it failed. */
  private def failure(position: Position, reaction: Reaction[Any, R]): Option[Throwable] = reaction match
    case Reaction.Unanswered(_, cause) =>
      Some(automation.port.fold(cause)(port => Unanswered(automation.name, port.name, position)(cause)))
    case Reaction.Undropped(_, rejected) =>
      Some(Defect.Undropped(automation.name, position, rejected.rejection.name))
    case Reaction.Idle | Reaction.Skipped(_) | Reaction.Called(_) | Reaction.Issued(_, _) | Reaction.Dropped(_, _) =>
      None

  /** What settling answers if `cause` failed the event that was `started`. */
  private def failed(started: Starts.Started, cause: Throwable): Settled.Failed =
    Settled.Failed(automation.name, positionOf(started.entry.key), started.failures)(cause)

  /** Counts that `cause` failed the event that was `started`. That sets the event aside, which its entry then says, or
    * gives it up, which deletes its entry. Either is reported, after what is to be reported `before`, unless another
    * node changed the entry meanwhile: then this is false, and counts nothing.
    *
    * @param ended
    *   when the try ended, given what time it is now, both by the runner's [[Backend.Registration.active]] clock
    */
  private def fail(starts: Starts[F], started: Starts.Started, cause: Throwable, ended: Instant => Instant)(
      before: F[Unit]
  ): F[Boolean] =
    val position = positionOf(started.entry.key)
    val failures = started.failures
    val exception = Runners.exceptionOf(cause)
    (registration, now).flatMapN: (registration, at) =>
      val active = registration.active(at)
      val (next, report) = retryIn(started.since, failures, ended(active), active) match
        case Some(retryIn) =>
          (
            Some(
              started.entry.copy(
                due = DateTime.truncated(at.plusNanos(retryIn.toNanos)),
                failure = Some(Backend.Entry.Failure(started.since, failures, exception))
              )
            ),
            Signal.Automation.SetAside(automation.name, position, failures, exception, retryIn)
          )
        case None => (None, Signal.Automation.GivenUp(automation.name, position, failures, exception))
      // Once it is written, nothing keeps the runner from saying so
      F.uncancelable(poll => poll(starts.fail(started, next)).flatTap((before *> signal(report)).whenA(_)))

  /** How long an event whose first try began at `since`, and whose `failures`th one ended at `ended`, waits for its next
    * one from `now` on: for its pause, or for as long as the automation still tries it, whichever is shorter. None if the
    * automation's time was over as the try ended, so the event is given up. All of them are
    * [[Backend.Registration.active]] times, so the runner's pauses take nothing of the automation's time.
    */
  private def retryIn(since: Instant, failures: Int, ended: Instant, now: Instant): Option[FiniteDuration] =
    // Qualified, as `scala.concurrent.duration.Duration` is imported
    def until(at: Instant): FiniteDuration = java.time.Duration.between(since, at).toNanos.max(0).nanoseconds
    val pause = settings.pauses.after(failures)
    automation.givesUpAfter match
      case None        => Some(pause)
      case Some(after) =>
        Option.when(until(ended) < after)(pause.min(after - until(now)).max(Duration.Zero))

  /** Deletes the entry of the event that was `started`, and then reports the event if it had failed before. */
  private def done(starts: Starts[F], started: Starts.Started): F[Unit] =
    F.uncancelable: poll =>
      poll(starts.done(started)) *>
        started.entry.failure.traverse_(failure =>
          signal(Signal.Automation.Recovered(automation.name, positionOf(started.entry.key), failure.times))
        )

private[store] object AutomationRunner:
  /** What handling an event once led to: its reaction, or what was thrown, and why the event is `left` undone, if it
    * is: because it failed, or because the runner pauses.
    */
  final case class Attempted[R](
      outcome: Either[Throwable, Reaction[Any, R]],
      left: Option[Settled.Failed | Settled.Paused]
  )

  /** What settling an automation left undone: the events that `failed`, in the order they did, and that the runner
    * `paused`, if it did, which ends it.
    */
  final case class Undone(failed: List[Settled.Failed], paused: Option[Settled.Paused]):
    /** This and what else was `left`. Of several calls that are refused at once, the latest time holds. */
    def and(left: Settled.Failed | Settled.Paused): Undone = left match
      case failure: Settled.Failed => copy(failed = failed :+ failure)
      case pause: Settled.Paused   => copy(paused = (paused.toList :+ pause).maxByOption(_.until))

  object Undone:
    val nothing: Undone = Undone(failed = Nil, paused = None)

  /** What a runner found to do, for the event whose try was `started`. */
  private enum Found[F[_]](val started: Starts.Started):
    /** It began to try the event: to handle `event`, which is as it is stored. If the port didn't answer `since` the
      * runner last paused, that is the pause there was then, which is over.
      */
    case Begun(override val started: Starts.Started, event: F[StoredEvent], since: Option[Backend.Pause])
        extends Found[F](started)

    /** The try crashed, which is to be counted. */
    case Crashed(override val started: Starts.Started) extends Found[F](started)

    val key: Backend.Entry.Key = started.entry.key

  /** The position of the event whose entry has the key `key`. */
  private def positionOf(key: Backend.Entry.Key): Position = key match
    case Backend.Entry.Key.Event(position) => position

  /** Whose turn it is: after an event that is due again comes a new one, and after a new one comes one that is due
    * again.
    */
  final private class Turns[F[_]](retried: Ref[F, Boolean])(using F: Async[F]):
    /** What `fresh` or `again` finds, whichever didn't have the last turn first. */
    def next[A](fresh: OptionT[F, A], again: OptionT[F, A]): F[Option[A]] =
      retried.get.flatMap: retried =>
        val newly = fresh.semiflatTap(_ => this.retried.set(false))
        val anew = again.semiflatTap(_ => this.retried.set(true))
        (if retried then newly.orElse(anew) else anew.orElse(newly)).value

  private object Turns:
    def apply[F[_]](using F: Async[F]): F[Turns[F]] = Ref.of[F, Boolean](false).map(new Turns(_))

  /** Whether `error`, which handling an event raised, is that event's failure: something that the automation or its
    * command declares threw, or Grimm refused what was read or written for it, which it will again as long as nothing
    * changes. Anything else is the store's: a lock that isn't free, a connection that is lost, or another application
    * version that took the store over.
    */
  private def blamesEvent(error: Throwable): Boolean = error match
    case _: (Defect.Replaced | Defect.LockTimeout) => false
    case _: (Defect | Unreactable)                 => true
    case _                                         => false
