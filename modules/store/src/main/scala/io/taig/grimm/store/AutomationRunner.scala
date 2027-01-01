package io.taig.grimm.store

import cats.data.NonEmptyList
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

  /** The steps of the runner, each of which starts to handle one event, up to the automation's concurrency at once: the
    * next one that triggers it, or one that is due again, in turns, so neither holds up the other. If there is nothing
    * to start, a step says what to rest until: that the first event that was set aside is due, or the runner's pause
    * over, or that one ended that is handled. Once the resource is released, whatever is still handled was canceled.
    */
  val steps: Resource[F, F[Option[Rest[F]]]] =
    Resource
      .eval((Turns[F], pausing).tupled)
      .flatMap: (turns, pausing) =>
        Window[F, Backend.Entry.Key](settings.concurrency).map: window =>
          window.step: running =>
            unlessPaused(registration => turns.next(take(registration), again(registration, running)))
              .map(_.fold(paused => Left(Some(paused.until)), identity))
              .map(_.map(started => started.entry.key -> attempt(pausing, started).void))

  /** Handles every event that triggers the automation up to the head, and every one that is due, and answers with what
    * it left undone, beside what was left `before`. It tries none of the events again that failed already, however
    * short their pause is, and starts nothing once it met a pause of the runner, so it ends.
    */
  def settle(before: Undone): F[Undone] =
    if before.paused.isDefined then F.pure(before)
    else
      (Resource.eval((Turns[F], pausing).tupled), Window[F, Backend.Entry.Key](settings.concurrency)).tupled.use:
        case ((turns, pausing), window) =>
          Ref
            .of[F, Undone](before)
            .flatMap: undone =>
              val step = window.step: running =>
                undone.get.flatMap: before =>
                  val tried = before.failed.map(failed => Backend.Entry.Key.Event(failed.position)).toSet
                  val found =
                    if before.paused.isDefined then F.pure(Right(Left(None)))
                    else
                      unlessPaused(registration =>
                        turns.next(take(registration), again(registration, running ++ tried))
                      )
                  found.flatMap:
                    case Left(paused) => undone.update(_.and(paused)).as(Left(Some(paused.until)))
                    case Right(found) =>
                      F.pure:
                        found.map: started =>
                          started.entry.key ->
                            attempt(pausing, started).flatMap(_.left.traverse_(left => undone.update(_.and(left))))
              step.iterateUntil(_.isDefined) *> window.settled *> undone.get

  /** Handles one event: one that is due again, or otherwise the next one that triggers the automation. None if there is
    * neither, or if the runner pauses.
    */
  val step: F[Option[Attempted[R]]] =
    unlessPaused(registration =>
      again(registration, besides = Set.empty).flatMap(_.fold(_ => take(registration), _.some.pure[F]))
    ).flatMap(_.toOption.flatten.traverse(started => pausing.flatMap(attempt(_, started))))

  /** What `find` finds to start, given the runner's registration, or that the runner pauses, if it does. */
  private def unlessPaused[A](find: Backend.Registration => F[A]): F[Either[Settled.Paused, A]] =
    (registration, now).flatMapN: (registration, at) =>
      registration.pause
        .filter(_.lasts(at))
        .map(pause => Settled.Paused(id, pause.until))
        .toLeft(registration)
        .traverse(find)

  /** Takes the next event after the checkpoint of `registration` that triggers the automation. None if there is none up
    * to the head, which the checkpoint is at by then.
    */
  private def take(registration: Backend.Registration): F[Option[Started[F]]] =
    backend.head.flatMap: head =>
      if registration.checkpoint >= head then F.pure(None)
      else
        now
          .flatMap: at =>
            backend.transaction: transaction =>
              transaction
                .events(trigger, after = registration.checkpoint, upTo = head, limit = Some(1))
                .flatMap: next =>
                  val started = next.headOption.map: event =>
                    Started(
                      Backend.Entry(
                        Backend.Entry.Key.Event(event.position),
                        tried = registration.active(at),
                        due = at,
                        failure = None
                      ),
                      F.pure(event),
                      registration.pause
                    )
                  Registry
                    .advance(id, registration, next.headOption.fold(head)(_.position))
                    .within(transaction)
                    .flatTap(moved =>
                      started.traverse_(started => transaction.writeEntry(id, started.entry)).whenA(moved)
                    )
                    .map(Option.when(_)(started))
          // Something changed the registration, such as another node that moved the checkpoint or a call that began a
          // pause, so this looks again
          .flatMap(_.fold(unlessPaused(take).map(_.toOption.flatten))(F.pure))

  /** The event that is due for longest, unless it is one of those `besides`. If none is due, when the first one will
    * be, if there is any.
    *
    * If it never failed, whatever it was started for before was cut off or refused as the runner paused. That was no
    * try, so this is its first one.
    */
  private def again(
      registration: Backend.Registration,
      besides: Set[Backend.Entry.Key]
  ): F[Either[Option[Instant], Started[F]]] =
    (backend.entries(id, limit = Some(besides.size + 1)), now).mapN: (entries, at) =>
      entries
        .find(entry => !besides(entry.key))
        .toRight(None)
        .flatMap: entry =>
          val begun = if entry.failure.isEmpty then entry.copy(tried = registration.active(at)) else entry
          Either.cond(!entry.due.isAfter(at), Started(begun, read(entry.key), registration.pause), Some(entry.due))

  /** The event whose entry has the key `key`, as it is stored. */
  private def read(key: Backend.Entry.Key): F[StoredEvent] = key match
    case Backend.Entry.Key.Event(position) =>
      backend
        .read(Query.All, after = Position(position.value - 1), upTo = position)
        .compile
        .last
        .flatMap(_.liftTo[F](IllegalStateException(s"There is no event at position ${position.value}")))

  /** Handles the event that was `started`, and then deletes its entry, or has the event [[fail]]. If its port asked to
    * be left alone, the runner pauses, and the entry stays as it was, so the event is due once the pause is over.
    * Raises what failed neither the event nor its reaction, and leaves the entry as it was then, too.
    */
  private def attempt(pausing: Pausing[F], started: Started[F]): F[Attempted[R]] =
    val position = started.entry.key match
      case Backend.Entry.Key.Event(position) => position
    pausing
      .attempt(started.since)(calling => started.event.flatMap(handle(_, calling)))
      .attempt
      .flatMap: outcome =>
        val refused = outcome match
          case Right(Reaction.Unanswered(_, cause)) => pausing.refused(started.since, cause)
          case _                                    => F.pure(None)
        refused.flatMap:
          case Some(until) => F.pure(Attempted(outcome, Some(Settled.Paused(id, until))))
          case None        =>
            outcome.fold(Option(_).filter(blamesEvent), failure(position, _)) match
              case Some(cause) =>
                fail(started.entry, position, cause).map(failed => Attempted(outcome, Some(failed)))
              case None => outcome.liftTo[F] *> done(started.entry, position).as(Attempted(outcome, left = None))

  /** What failed the event at `position`, if `reaction` to it says that it failed. */
  private def failure(position: Position, reaction: Reaction[Any, R]): Option[Throwable] = reaction match
    case Reaction.Unanswered(_, cause) =>
      Some(automation.port.fold(cause)(port => Unanswered(automation.name, port.name, position)(cause)))
    case Reaction.Undropped(_, rejected) =>
      Some(Defect.Undropped(automation.name, position, rejected.rejection.name))
    case Reaction.Idle | Reaction.Skipped(_) | Reaction.Called(_) | Reaction.Issued(_, _) | Reaction.Dropped(_, _) =>
      None

  /** Counts one more failure, by `cause`, of the event at `position`, whose entry is `entry`. That sets the event
    * aside, which its entry then says, or gives it up, which deletes its entry. Either is reported, unless another node
    * was done with the event meanwhile.
    */
  private def fail(entry: Backend.Entry, position: Position, cause: Throwable): F[Settled.Failed] =
    val failures = entry.failure.fold(1)(_.times + 1)
    val exception = Runners.exceptionOf(cause)
    (registration, now)
      .flatMapN: (registration, at) =>
        // Once it is written, nothing keeps the runner from saying so
        F.uncancelable: poll =>
          retryIn(entry.tried, failures, registration.active(at)) match
            case Some(retryIn) =>
              val failed = entry.copy(
                due = DateTime.truncated(at.plusNanos(retryIn.toNanos)),
                failure = Some(Backend.Entry.Failure(failures, exception))
              )
              poll(backend.transaction(_.updateEntry(id, failed))).flatMap(
                signal(Signal.Automation.SetAside(automation.name, position, failures, exception, retryIn)).whenA(_)
              )
            case None =>
              poll(backend.transaction(_.deleteEntry(id, entry.key)))
                .flatMap(signal(Signal.Automation.GivenUp(automation.name, position, failures, exception)).whenA(_))
      .as(Settled.Failed(automation.name, position, failures)(cause))

  /** How long an event that was first tried at `tried`, and failed for the `failures`th time at `at`, waits for its
    * next try: for its pause, or for as long as the automation still tries it, whichever is shorter. None if the
    * automation's time is over, so the event is given up. Both times are [[Backend.Registration.active]] ones, so the
    * runner's pauses take nothing of that time.
    */
  private def retryIn(tried: Instant, failures: Int, at: Instant): Option[FiniteDuration] =
    val pause = settings.pauses.after(failures)
    automation.givesUpAfter match
      case None        => Some(pause)
      case Some(after) =>
        // Qualified, as `scala.concurrent.duration.Duration` is imported
        val left = after - java.time.Duration.between(tried, at).toNanos.max(0).nanoseconds
        Option.when(left > Duration.Zero)(pause.min(left))

  /** Deletes the `entry` of the event at `position`, and then reports the event if it had failed before. */
  private def done(entry: Backend.Entry, position: Position): F[Unit] =
    F.uncancelable: poll =>
      poll(backend.transaction(_.deleteEntry(id, entry.key))) *>
        entry.failure.traverse_(failure =>
          signal(Signal.Automation.Recovered(automation.name, position, failure.times))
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

  /** An event that a runner begins to handle: its entry, the event as it is stored, and the pause there was when it was
    * started, over by then, if the port didn't answer `since`.
    */
  final private case class Started[F[_]](entry: Backend.Entry, event: F[StoredEvent], since: Option[Backend.Pause])

  /** Whose turn it is: after an event that is due again comes a new one, and after a new one comes one that is due
    * again.
    */
  final private class Turns[F[_]](retried: Ref[F, Boolean])(using F: Async[F]):
    /** What `fresh` or `again` finds, whichever didn't have the last turn first. If neither does, what `again` says
      * instead.
      */
    def next[A, B](fresh: F[Option[A]], again: F[Either[B, A]]): F[Either[B, A]] =
      retried.get.flatMap: retried =>
        val newly = fresh.flatTap(_.traverse_(_ => this.retried.set(false)))
        val anew = again.flatTap(_.traverse_(_ => this.retried.set(true)))
        if retried then newly.flatMap(_.fold(anew)(_.asRight[B].pure[F]))
        else anew.flatMap(_.fold(instead => newly.map(_.toRight(instead)), _.asRight[B].pure[F]))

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
