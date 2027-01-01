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
  * @param handle
  *   handles an event as it is stored, at the head as it is by then
  */
final private[store] class AutomationRunner[F[_], R](
    backend: Backend[F],
    automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
    settings: Store.Settings.Automation,
    handle: StoredEvent => F[Reaction[Any, R]],
    now: F[Instant],
    signal: Signal => F[Unit]
)(using F: Async[F]):
  import AutomationRunner.*

  val id: RunnerId = RunnerId.Automation(automation.name)

  private val trigger: Query = Query.Items(NonEmptyList.one(automation.trigger))

  /** The automation's checkpoint, which acquiring the store registered. */
  val checkpoint: F[Position] =
    backend.registry.flatMap(
      _.get(id)
        .map(_.checkpoint)
        .liftTo[F](IllegalStateException(s"The automation ${automation.name} isn't registered"))
    )

  /** The steps of the runner, each of which starts to handle one event, up to the automation's concurrency at once: the
    * next one that triggers it, or one that is due again, in turns, so neither holds up the other. If there is nothing
    * to start, a step says what to rest until: that the first event that was set aside is due, or that one ended that
    * is handled. Once the resource is released, whatever is still handled was canceled.
    */
  val steps: Resource[F, F[Option[Rest[F]]]] =
    Resource
      .eval(Turns[F])
      .flatMap: turns =>
        Window[F, Backend.Entry.Key](settings.concurrency).map: window =>
          window.step: running =>
            turns.next(take, again(running)).map(_.map(started => started.entry.key -> attempt(started).void))

  /** Handles every event that triggers the automation up to the head, and every one that is due, and answers with those
    * that failed. It tries none of the events again that `failed` already, however short their pause is, so it ends.
    */
  def settle(failed: List[Settled.Failed]): F[List[Settled.Failed]] =
    (Resource.eval(Turns[F]), Window[F, Backend.Entry.Key](settings.concurrency)).tupled.use: (turns, window) =>
      Ref
        .of[F, List[Settled.Failed]](failed)
        .flatMap: failed =>
          val step = window.step: running =>
            failed.get.flatMap: before =>
              val tried = before.map(failed => Backend.Entry.Key.Event(failed.position)).toSet
              turns
                .next(take, again(running ++ tried))
                .map:
                  _.map: started =>
                    started.entry.key ->
                      attempt(started).flatMap(_.failed.traverse_(failure => failed.update(_ :+ failure)))
          step.iterateUntil(_.isDefined) *> window.settled *> failed.get

  /** Handles one event: one that is due again, or otherwise the next one that triggers the automation. None if there is
    * neither.
    */
  val step: F[Option[Attempted[R]]] =
    again(besides = Set.empty).flatMap(_.fold(_ => take, _.some.pure[F])).flatMap(_.traverse(attempt))

  /** Takes the next event after the checkpoint that triggers the automation. None if there is none up to the head,
    * which the checkpoint is at by then.
    */
  private def take: F[Option[Started[F]]] =
    (backend.head, checkpoint).flatMapN: (head, from) =>
      if from >= head then F.pure(None)
      else
        now
          .flatMap: at =>
            backend.transaction: transaction =>
              transaction
                .events(trigger, after = from, upTo = head, limit = Some(1))
                .flatMap: next =>
                  val started = next.headOption.map: event =>
                    Started(
                      Backend.Entry(Backend.Entry.Key.Event(event.position), tried = at, due = at, failure = None),
                      F.pure(event)
                    )
                  Registry
                    .advance(id, from, next.headOption.fold(head)(_.position))
                    .within(transaction)
                    .flatTap(moved =>
                      started.traverse_(started => transaction.writeEntry(id, started.entry)).whenA(moved)
                    )
                    .map(Option.when(_)(started))
          // Another node moved the checkpoint, so this one goes on from where that one left it
          .flatMap(_.fold(take)(F.pure))

  /** The event that is due for longest, unless it is one of those `besides`. If none is due, when the first one will
    * be, if there is any.
    *
    * If it never failed, whatever started it before was cut off. That was no try, so this is its first one.
    */
  private def again(besides: Set[Backend.Entry.Key]): F[Either[Option[Instant], Started[F]]] =
    (backend.entries(id, limit = Some(besides.size + 1)), now).mapN: (entries, at) =>
      entries
        .find(entry => !besides(entry.key))
        .toRight(None)
        .flatMap: entry =>
          val tried = if entry.failure.isEmpty then entry.copy(tried = at) else entry
          Either.cond(!entry.due.isAfter(at), Started(tried, read(entry.key)), Some(entry.due))

  /** The event whose entry has the key `key`, as it is stored. */
  private def read(key: Backend.Entry.Key): F[StoredEvent] = key match
    case Backend.Entry.Key.Event(position) =>
      backend
        .read(Query.All, after = Position(position.value - 1), upTo = position)
        .compile
        .last
        .flatMap(_.liftTo[F](IllegalStateException(s"There is no event at position ${position.value}")))

  /** Handles the event that was `started`, and then deletes its entry, or has the event [[fail]]. Raises what failed
    * neither the event nor its reaction, and leaves the entry as it was.
    */
  private def attempt(started: Started[F]): F[Attempted[R]] =
    val position = started.entry.key match
      case Backend.Entry.Key.Event(position) => position
    started.event
      .flatMap(handle)
      .attempt
      .flatMap: outcome =>
        outcome.fold(Option(_).filter(blamesEvent), failure(position, _)) match
          case Some(cause) =>
            fail(started.entry, position, cause).map(failed => Attempted(outcome, Some(failed)))
          case None => outcome.liftTo[F] *> done(started.entry, position).as(Attempted(outcome, failed = None))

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
    now
      .flatMap: at =>
        // Once it is written, nothing keeps the runner from saying so
        F.uncancelable: poll =>
          retryIn(entry.tried, failures, at) match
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
    * automation's time is over, so the event is given up.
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
  /** What handling an event once led to: its reaction, or what was thrown, and how the event `failed`, if it did. */
  final case class Attempted[R](outcome: Either[Throwable, Reaction[Any, R]], failed: Option[Settled.Failed])

  /** An event that a runner begins to handle: its entry, and the event as it is stored. */
  final private case class Started[F[_]](entry: Backend.Entry, event: F[StoredEvent])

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
