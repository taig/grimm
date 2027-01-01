package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Async
import cats.syntax.all.*
import io.circe.Json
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
    * @param readModels
    *   the read models that the `backend` keeps, among them the one whose rows the job takes
    * @param arguments
    *   what the job's lookup is asked with at a time
    * @param handle
    *   handles a row as it was when it was taken. It is given what each call of the port has to go through, as
    *   [[Pausing.attempt]] says
    */
  def apply[F[_]: Async, K, S, R](
      backend: Backend[F],
      node: UUID,
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      readModels: List[Backend.ReadModel],
      settings: Store.Settings.Job,
      arguments: Instant => F[List[Option[Json]]],
      handle: (Job.Taken[K, S], F[Any] => F[Any]) => F[Reaction[Any, R]],
      now: F[Instant],
      signal: Signal => F[Unit]
  ): AttemptRunner[F, R] =
    AttemptRunner(
      backend,
      node,
      settings.concurrency,
      Rows(backend, job, readModels, settings.pauses, arguments, handle, now),
      now,
      signal
    )

  /** The rows that `job` takes, each of which waits for one of the `pauses` once it failed. */
  final private class Rows[F[_], K, S, R](
      backend: Backend[F],
      job: Job[?, K, S, ?, ?, ?, ?, ?, ?],
      readModels: List[Backend.ReadModel],
      pauses: Store.Settings.Backoff,
      arguments: Instant => F[List[Option[Json]]],
      handle: (Job.Taken[K, S], F[Any] => F[Any]) => F[Reaction[Any, R]],
      now: F[Instant]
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

    override val id: RunnerId = RunnerId.Job(job.name)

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
        tried: Set[Backend.Entry.Taken]
    ): F[Looked[F, R]] =
      now.flatMap(at => arguments(at).tupleLeft(at)).flatMap: (at, arguments) =>
        def from(besides: Set[Backend.Entry.Key], limit: Int): F[Looked[F, R]] =
          backend
            .startable(readModel.id, job.lookup.name, arguments, id, at, limit)
            .flatMap: startable =>
              startable.find(found => !besides(keyOf(found.row)) && !tried(takenOf(found.row))) match
                case Some(found) =>
                  begin(readModel, starts, registration, at, found)
                    .flatMap(_.fold(from(besides + keyOf(found.row), limit + 1))(F.pure))
                case None if startable.sizeIs < limit =>
                  idle(readModel, starts, arguments, at, besides ++ startable.map(found => keyOf(found.row)))
                case None => from(besides, limit * 2)
        from(besides = running, limit = running.size + 1)

    /** Begins to try the row that was `found`. None if another node may still work on it. If the last try of the row as
      * it is crashed, this finds that, and doesn't begin another one. What failed the row as it was before doesn't count
      * anymore.
      */
    private def begin(
        readModel: Backend.ReadModel,
        starts: Starts[F],
        registration: Backend.Registration,
        at: Instant,
        found: Backend.Startable
    ): F[Option[Looked[F, R]]] =
      val taken = takenOf(found.row)
      val counting = found.entry.filter(_.taken == taken)
      found.entry
        .traverse(starts.last)
        .flatMap:
          case Some(Starts.Last.Running)                                => F.pure(None)
          case Some(Starts.Last.Crashed(started)) if counting.isDefined => F.pure(Some(Crash(started, Open(found.row))))
          case _                                                        =>
            val entry = counting.getOrElse(Backend.Entry(taken, due = at, failure = None, start = None))
            backend
              .transaction: transaction =>
                starts.begin(transaction, found.entry, entry, registration.active(at)):
                  transaction
                    .rows(NonEmptyList.one(readModel -> List(found.row.key)))
                    .map(_.get(readModel.id).flatMap(_.find(_.position == found.row.position)))
              .map: begun =>
                Some:
                  begun.fold(Changed())((started, row) => Begun(started, Open(row), registration.pause))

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
                .last(entry)
                .flatMap:
                  case Starts.Last.Running => idle(readModel, starts, arguments, at, besides + entry.key)
                  case _                   => backend.transaction(_.swapEntry(id, entry, next = None)).as(Changed())
            case first =>
              backend
                .backlog(readModel.id, job.lookup.name, arguments)
                .map(backlog => Idle((first.map(_.due).toList ++ backlog.later.map(_.first)).minOption))

    private def takenOf(row: Backend.Row): Backend.Entry.Taken = Backend.Entry.Taken.Row(row.key, row.position)

    private def keyOf(row: Backend.Row): Backend.Entry.Key = Backend.Entry.Key.Row(row.key)

    /** The open `row`, which the job works on. */
    final private class Open(row: Backend.Row) extends Work[F, R]:
      override val tried: Tried = Tried.Row(job.name, row.key, row.position)

      override def handle(calling: F[Any] => F[Any]): F[Reaction[Any, R]] =
        F.fromEither(Store.decoded(job.lookup.readModel, row))
          .flatMap(decoded => Rows.this.handle(Job.Taken(decoded, row.position), calling))

      /** For its pause, for good: nothing gives a row up yet (#180). */
      override def retryIn(started: Starts.Started, ended: Instant, now: Instant): Option[FiniteDuration] =
        Some(pauses.after(started.failures))

      /** No signal speaks of a row yet (#180). */
      override def report(ended: Ended): F[Unit] = F.unit
