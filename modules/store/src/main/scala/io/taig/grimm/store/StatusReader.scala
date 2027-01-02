package io.taig.grimm.store

import cats.effect.Async
import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Job
import io.taig.grimm.Position
import io.taig.grimm.Query

import java.time.Instant
import java.util.UUID

/** Reads the [[Status]] of the store behind `backend`, whose event model is `model`, piece by piece, as
  * [[Store.status]] says.
  *
  * @param asynchronous
  *   the read models that have a runner
  * @param erasure
  *   the erasure runner
  * @param settings
  *   which say what the node that is asked switches off
  */
final private[store] class StatusReader[F[_]](
    backend: Backend[F],
    model: EventModel[?, ?, ?, ?, ?, ?, ?, ?],
    asynchronous: List[Backend.ReadModel],
    erasure: RunnerId.Erasure,
    settings: Store.Settings,
    now: F[Instant]
)(using F: Async[F]):
  val status: F[Status] =
    for
      // The registry once, before the head, so that every runner is read at the same moment and none is past the head
      registry <- backend.registry
      head <- backend.head
      asked <- now
      // A node that stops takes back what it attempts, and then gives the lock up at once. So the lock comes first
      runnerLock <- backend.runnerLockHolder
      registered = Registry.registered[F](registry, _)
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
      erasing <- registered(erasure).flatMap: registration =>
        progress(registration.checkpoint, untried = None, head, asked)
          .map(Status.Runner.Erasure(erasure, _, Status.State.following(registration)))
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
      search <- Backend.Search.of(job.lookup, job.taking.arguments(asked)).liftTo[F]
      workload <- backend.workload(
        search,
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
    recorded
      .map(_.map(Time.between(_, asked)))
      .map(Status.Progress(checkpoint, _))
