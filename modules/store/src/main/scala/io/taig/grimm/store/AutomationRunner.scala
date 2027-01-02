package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Ref
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

private[store] object AutomationRunner:
  /** The runner of `automation`: it takes the events that trigger it, in their order, and has each one handled.
    *
    * Taking an event moves the checkpoint past it and writes an entry that it was started, in one transaction. So the
    * checkpoint says which events were taken, and the entries which of those are still open. An event that failed is
    * set aside (ADR 0065). Once it fails after the time for which the automation tries an event, it is given up.
    *
    * New events and those that are due again take turns, so neither hold up the other.
    *
    * @param handle
    *   handles an event as it is stored, at the head as it is by then. It is given what each call of the port has to go
    *   through, as [[Pausing.attempt]] says
    */
  def apply[F[_]: Async, R](
      backend: Backend[F],
      node: UUID,
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
      settings: Store.Settings.Automation,
      handle: (StoredEvent, F[Any] => F[Any]) => F[Reaction[Any, R]],
      now: F[Instant],
      signal: Signal => F[Unit]
  ): AttemptRunner[F, R] =
    AttemptRunner(
      backend,
      node,
      settings.concurrency,
      Triggers(backend, automation, settings.pauses, handle, now, signal),
      now,
      signal
    )

  /** The events that trigger `automation`, each of which waits for one of the `pauses` once it failed. */
  final private class Triggers[F[_], R](
      backend: Backend[F],
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
      pauses: Store.Settings.Doubling,
      handle: (StoredEvent, F[Any] => F[Any]) => F[Reaction[Any, R]],
      now: F[Instant],
      signal: Signal => F[Unit]
  )(using F: Async[F])
      extends AttemptRunner.Source[F, R]:
    import AttemptRunner.Begun
    import AttemptRunner.Changed
    import AttemptRunner.Crash
    import AttemptRunner.Ended
    import AttemptRunner.Idle
    import AttemptRunner.Looked
    import AttemptRunner.Looking
    import AttemptRunner.Work

    override val id: RunnerId = RunnerId.Automation(automation.name)

    override val port: Option[String] = automation.port.map(_.name)

    private val trigger: Query = Query.Items(NonEmptyList.one(automation.trigger))

    override val looking: F[Looking[F, R]] = Turns[F].map: turns =>
      (starts, registration, running, tried) =>
        turns.next(
          take(starts, registration),
          again(
            starts,
            registration,
            besides = running ++ tried.map(tried => Backend.Entry.Key.Event(tried.position))
          )
        )

    /** Takes the next event after the checkpoint of `registration` that triggers the automation. Idle if there is none
      * up to the head, which the checkpoint is at by then.
      */
    private def take(starts: Starts[F], registration: Backend.Registration): F[Looked[F, R]] =
      backend.head.flatMap: head =>
        if registration.checkpoint >= head then F.pure(Idle(due = None))
        else
          now.flatMap: at =>
            backend.transaction: transaction =>
              def begin(event: StoredEvent): F[Looked[F, R]] =
                val entry =
                  Backend.Entry(Backend.Entry.Taken.Event(event.position), due = at, failure = None, start = None)
                starts
                  .take(transaction, entry, registration.active(at))
                  .map(_.fold(Changed()): started =>
                    Begun(started, Triggered(event.position, F.pure(event)), registration.pause))
              transaction
                .events(trigger, after = registration.checkpoint, upTo = head, limit = Some(1))
                .map(_.headOption)
                .flatMap: next =>
                  Registry
                    .advance(id, registration, next.fold(head)(_.position))
                    .tryIn(transaction)
                    .flatMap:
                      case true => next.fold[F[Looked[F, R]]](F.pure(Idle(due = None)))(begin)
                      // Such as another node that moved the checkpoint, or a call that began a pause
                      case false => F.pure(Changed())

    /** The event that is due for longest, unless it is one of those `besides` or another node may still handle it. If
      * none is due, when the first one will be, if there is any. If the last attempt at it crashed, this finds that,
      * and doesn't begin another one.
      */
    private def again(
        starts: Starts[F],
        registration: Backend.Registration,
        besides: Set[Backend.Entry.Key]
    ): F[Looked[F, R]] =
      (backend.entries(id, limit = Some(besides.size + 1)), now).flatMapN: (entries, at) =>
        entries.find(entry => !besides(entry.key)) match
          case None                                 => F.pure(Idle(due = None))
          case Some(entry) if entry.due.isAfter(at) => F.pure(Idle(Some(entry.due)))
          case Some(entry)                          =>
            val position = entry.taken.position
            val work = Triggered(position, read(position))
            starts
              .retry(entry, registration.active(at))
              .flatMap:
                case Starts.Beginning.Begun(started, _) => F.pure(Begun(started, work, registration.pause))
                case Starts.Beginning.Crashed(started)  => F.pure(Crash(started, work))
                case Starts.Beginning.Running           => again(starts, registration, besides + entry.key)
                case Starts.Beginning.Changed           => F.pure(Changed())

    /** The event at `position`, as it is stored. */
    private def read(position: Position): F[StoredEvent] =
      backend
        .read(Query.All, after = Position(position.value - 1), upTo = position)
        .compile
        .last
        .flatMap(_.liftTo[F](IllegalStateException(s"There is no event at position ${position.value}")))

    /** The `event` at `position`, which the automation handles. */
    final private class Triggered(position: Position, event: F[StoredEvent]) extends Work[F, R]:
      override val tried: Tried = Tried.Event(automation.name, position)

      override def handle(calling: F[Any] => F[Any]): F[Reaction[Any, R]] =
        event.flatMap(Triggers.this.handle(_, calling))

      /** It is done with once it was handled, whatever came of that, as its checkpoint is past it. */
      override def unmoved(reaction: Reaction[Any, R]): F[Option[Throwable]] = F.pure(None)

      /** For its pause, or for as long as the automation still tries it, whichever is shorter. None if the automation's
        * time was over as the attempt ended, so the event is given up. That time stands still while the runner pauses,
        * as all of these times are [[Backend.Registration.active]] ones.
        */
      override def retryIn(started: Starts.Started, ended: Instant, now: Instant): Option[FiniteDuration] =
        // Qualified, as `scala.concurrent.duration.Duration` is imported
        def until(at: Instant): FiniteDuration =
          java.time.Duration.between(started.since, at).toNanos.max(0).nanoseconds
        val pause = pauses.after(started.failures)
        automation.givesUpAfter match
          case None        => Some(pause)
          case Some(after) =>
            Option.when(until(ended) < after)(pause.min(after - until(now)).max(Duration.Zero))

      /** Once an event is given up, nothing is left of it. */
      override val followedUp: Boolean = false

      override def report(ended: Ended): F[Unit] = signal:
        ended match
          case Ended.Crashed(node)                        => Signal.Automation.Crashed(automation.name, position, node)
          case Ended.Failed(failures, exception, retryIn) =>
            Signal.Automation.SetAside(automation.name, position, failures, exception, retryIn)
          case Ended.LastFailed(failures, exception) =>
            Signal.Automation.GivenUp(automation.name, position, failures, exception)
          case Ended.Succeeded(before, _) => Signal.Automation.Recovered(automation.name, position, before.times)

  /** Whose turn it is: after an event that is due again comes a new one, and after a new one comes one that is due
    * again.
    */
  final private class Turns[F[_]](retried: Ref[F, Boolean])(using F: Async[F]):
    /** What `fresh` or `again` finds, whichever didn't have the last turn first. If neither does, what `again` says
      * instead.
      */
    def next[R](
        fresh: F[AttemptRunner.Looked[F, R]],
        again: F[AttemptRunner.Looked[F, R]]
    ): F[AttemptRunner.Looked[F, R]] =
      retried.get.flatMap: retried =>
        val newly = fresh.flatTap(taken(_, retried = false))
        val anew = again.flatTap(taken(_, retried = true))
        if retried then
          newly.flatMap:
            case AttemptRunner.Idle(_) => anew
            case found                 => F.pure(found)
        else
          anew.flatMap:
            case idle: AttemptRunner.Idle[F, R] =>
              newly.map:
                case AttemptRunner.Idle(_) => idle
                case found                 => found
            case found => F.pure(found)

    private def taken[R](looked: AttemptRunner.Looked[F, R], retried: Boolean): F[Unit] = looked match
      case _: AttemptRunner.Found[F, R] => this.retried.set(retried)
      case _                            => F.unit

  private object Turns:
    def apply[F[_]](using F: Async[F]): F[Turns[F]] = Ref.of[F, Boolean](false).map(new Turns(_))
