package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Async
import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Event
import io.taig.grimm.Job
import io.taig.grimm.Reaction

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

private[store] object JobRunner:
  /** The runner of `job`: it takes the rows that are due, the most urgent one first, and has each one handled (ADR
    * 0071).
    *
    * What is open is what the job's lookup finds, so nothing is written of a row before it is started. Its entry says
    * that from then on, until its command was accepted. If it failed, the entry says how often, and when the row may be
    * taken again. An entry holds the position that the row had as it was taken. Once the row is at another one, it is
    * another piece of work, of which the entry says nothing.
    *
    * A row that failed as often as the job declares attempts has used them up. Then the job gives it up with its last
    * command, and calls the port for it no more (ADR 0072). Whether it did follows from how often it failed, so nothing
    * else is kept of it.
    *
    * @param readModels
    *   the read models that the `backend` keeps, among them the one whose rows the job takes
    * @param arguments
    *   what the job's lookup is asked with at a time
    * @param attempt
    *   makes one attempt at a row as it was when it was taken. It is given what each call of the port has to go
    *   through, as [[Pausing.attempt]] says
    * @param giveUp
    *   gives a row up as it was when it was taken
    */
  def apply[F[_]: Async, K, S, M](
      backend: Backend[F],
      node: UUID,
      job: Job[?, K, S, ?, ?, ?, ?, ?, M],
      readModels: List[Backend.ReadModel],
      settings: Store.Settings.Job,
      arguments: Instant => F[List[Option[Json]]],
      attempt: (Job.Taken[K, S], F[Any] => F[Any]) => F[Reacted[M]],
      giveUp: Job.Taken[K, S] => F[Reacted[M]],
      now: F[Instant],
      signal: Signal => F[Unit]
  ): AttemptRunner[F, List[Event[Any, M]]] =
    AttemptRunner(
      backend,
      node,
      settings.concurrency,
      Rows(backend, job, readModels, settings.pauses, arguments, attempt, giveUp, now, signal),
      now,
      signal
    )

  /** What a step of a job with the metadata `M` leads to, with the events that its command was accepted with. */
  private type Reacted[M] = Reaction[Any, List[Event[Any, M]]]

  /** The rows that `job` takes, each of which waits for one of the `pauses` once it failed. */
  final private class Rows[F[_], K, S, M](
      backend: Backend[F],
      job: Job[?, K, S, ?, ?, ?, ?, ?, M],
      readModels: List[Backend.ReadModel],
      pauses: Store.Settings.Doubling,
      arguments: Instant => F[List[Option[Json]]],
      attempt: (Job.Taken[K, S], F[Any] => F[Any]) => F[Reacted[M]],
      giveUp: Job.Taken[K, S] => F[Reacted[M]],
      now: F[Instant],
      signal: Signal => F[Unit]
  )(using F: Async[F])
      extends AttemptRunner.Source[F, List[Event[Any, M]]]:
    private type R = List[Event[Any, M]]

    import AttemptRunner.Begun
    import AttemptRunner.Changed
    import AttemptRunner.Crash
    import AttemptRunner.Ended
    import AttemptRunner.Idle
    import AttemptRunner.Looked
    import AttemptRunner.Looking
    import AttemptRunner.Work

    override val id: RunnerId.Attempting = RunnerId.Job(job.name)

    override val port: Option[String] = job.port.map(_.name)

    override val looking: F[Looking[F, R]] =
      F.fromEither(Backend.declared(readModels, job.lookup.readModel.id, job.lookup.name))
        .map((readModel, _) => next(readModel, _, _, _, _))

    /** Starts at the top each time, as something more urgent may have been asked for since the last look. The rows that
      * run are on the list as well, so it asks for as many more, and for twice as many each time that it may take none
      * of those it was given.
      */
    private def next(
        readModel: Backend.ReadModel,
        starts: Starts[F],
        registration: Backend.Registration,
        running: Set[Backend.Entry.Key],
        tried: Set[Tried]
    ): F[Looked[F, R]] =
      now
        .flatMap(at => arguments(at).tupleLeft(at))
        .flatMap: (at, arguments) =>
          def from(besides: Set[Backend.Entry.Key], limit: Int): F[Looked[F, R]] =
            backend
              .startable(readModel.id, job.lookup.name, arguments, id, at, limit)
              .flatMap: startable =>
                startable.find(found => !besides(keyOf(found.row)) && !tried(Open(found.row, found.entry).tried)) match
                  case Some(found) =>
                    begin(readModel, starts, registration, at, found)
                      .flatMap(_.fold(from(besides + keyOf(found.row), limit + 1))(F.pure))
                  case None if startable.sizeIs < limit =>
                    idle(readModel, starts, arguments, at, besides ++ startable.map(found => keyOf(found.row)))
                  case None => from(besides, limit * 2)
          from(besides = running, limit = running.size + 1)

    /** Begins to try the row that was `found`. None if another node may still work on it. If the last attempt at the
      * row as it is crashed, this finds that, and doesn't begin another one.
      */
    private def begin(
        readModel: Backend.ReadModel,
        starts: Starts[F],
        registration: Backend.Registration,
        at: Instant,
        found: Backend.Startable
    ): F[Option[Looked[F, R]]] =
      val entry = Backend.Entry(takenOf(found.row), due = at, failure = None, start = None)
      starts
        .begin(found.entry, entry, registration.active(at)):
          _.rows(NonEmptyList.one(readModel -> List(found.row.key)))
            .map(_.get(readModel.id).flatMap(_.find(_.position == found.row.position)))
        .map:
          case Starts.Beginning.Begun(started, row) =>
            Some(Begun(started, Open(row, Some(started.entry)), registration.pause))
          case Starts.Beginning.Crashed(started) => Some(Crash(started, Open(found.row, Some(started.entry))))
          case Starts.Beginning.Running          => None
          case Starts.Beginning.Changed          => Some(Changed())

    /** There is nothing to take, now that every row that is open at the time `at` is one of those `besides`. So this is
      * to rest until the next row is due, or the first one that failed may be taken again. An entry that is due without
      * its row being open is of a row that changed since, or is off the list, so it goes.
      */
    private def idle(
        readModel: Backend.ReadModel,
        starts: Starts[F],
        arguments: List[Option[Json]],
        at: Instant,
        besides: Set[Backend.Entry.Key]
    ): F[Looked[F, R]] =
      backend
        .entries(id, limit = Some(besides.size + 1))
        .flatMap: entries =>
          entries.find(entry => !besides(entry.key)) match
            case Some(entry) if !entry.due.isAfter(at) =>
              starts
                .running(entry)
                .ifM(
                  idle(readModel, starts, arguments, at, besides + entry.key),
                  backend.transaction(_.swapEntry(id, entry, next = None)).as(Changed())
                )
            case first =>
              backend
                .backlog(readModel.id, job.lookup.name, arguments)
                .map(backlog => Idle((first.map(_.due).toList ++ backlog.later.map(_.first)).minOption))

    private def takenOf(row: Backend.Row): Backend.Entry.Taken = Backend.Entry.Taken.Row(row.key, row.position)

    private def keyOf(row: Backend.Row): Backend.Entry.Key = Backend.Entry.Key.Row(row.key)

    /** The open `row`, which the job works on, if `entry` is the one it has of it, or has of it as it was before. */
    final private class Open(row: Backend.Row, entry: Option[Backend.Entry]) extends Work[F, R]:
      /** Whether all of its attempts failed, so that it is to be given up. */
      private val exhausted: Boolean =
        entry.filter(_.taken == takenOf(row)).exists(_.exhausted(job.attempts))

      override val tried: Tried.Row | Tried.GivingUp =
        if exhausted then Tried.GivingUp(job.name, row.key, row.position)
        else Tried.Row(job.name, row.key, row.position)

      override def handle(calling: F[Any] => F[Any]): F[Reacted[M]] =
        F.fromEither(Store.decoded(job.lookup.readModel, row))
          .map(Job.Taken(_, row.position))
          .flatMap(taken => if exhausted then giveUp(taken) else attempt(taken, calling))

      /** An `Unmoved` if no event was folded into the row since it was taken, neither one of the job's command nor
        * another one. Then it is as it was, and the job finds it again: its state is the same, so are the arguments of
        * the lookup, and what was due stays so.
        */
      override def unmoved(reaction: Reacted[M]): F[Option[Throwable]] =
        backend
          .rows(job.lookup.readModel.id, List(row.key))
          .map(_.find(_.position == row.position).as(Defect.Unmoved(tried, reaction.ending(_.map(_.eventType)))))

      /** For its pause. None if that was its last attempt. Giving it up has no last one, and waits for the longest
        * pause each time.
        */
      override def retryIn(started: Starts.Started, ended: Instant, now: Instant): Option[FiniteDuration] =
        if exhausted then Some(pauses.limit)
        else Option.when(started.failures < job.attempts)(pauses.after(started.failures))

      /** The last command. */
      override val followedUp: Boolean = true

      override def report(ended: Ended): F[Unit] = signal:
        ended match
          case Ended.Crashed(node) => Signal.Job.Crashed(job.name, row.key, row.position, node)
          case Ended.Failed(failures, exception, retryIn) if exhausted =>
            Signal.Job.GivingUpFailed(job.name, row.key, row.position, failures, exception, retryIn)
          case Ended.Failed(failures, exception, retryIn) =>
            Signal.Job.Failed(job.name, row.key, row.position, failures, exception, Some(retryIn))
          case Ended.LastFailed(failures, exception) =>
            Signal.Job.Failed(job.name, row.key, row.position, failures, exception, retryIn = None)
          // The last command was accepted. If it wasn't, something else changed the row
          case Ended.Succeeded(before, Reaction.Issued(_, _)) if exhausted =>
            Signal.Job.GivenUp(job.name, row.key, row.position, before.times, before.exception)
          case Ended.Succeeded(before, _) => Signal.Job.Recovered(job.name, row.key, row.position, before.times)
