package io.taig.grimm.store

import cats.MonadThrow
import cats.effect.Resource
import cats.effect.Temporal
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Unreactable

import scala.concurrent.duration.FiniteDuration

/** What runs a store's runners: the runner lock that decides which node runs them, a loop per async read model that
  * catches it up, step by step, each step one commit of at most a batch of events and the checkpoint they move, a loop
  * that runs the erasure runner, and a loop per automation, each step one event. All of it polls: nothing tells a
  * runner that an event was appended.
  */
private[grimm] object Runners:
  /** Runs `readModels`' loops, which catch up through `commits`, `erasure`'s and `automations`' for as long as `node`
    * holds the runner lock of the tenure numbered `tenure`, and stands by while another node does, asking for it every
    * [[Store.Settings.standby]]. Cancelling it stops the loops, and then gives the lock up.
    *
    * It ends on its own only once another application version took the store over, which every write of `backend` is
    * refused for from then on: whatever finds that out first, a loop or an ask for the lock, stops all of them for
    * good.
    *
    * Losing the lock, which a node does along with its connection to the store, stops the loops, and it asks for the
    * lock again. The checkpoints keep a node that lost the lock without noticing yet from folding anything twice.
    * Taking and losing the lock are reported to `signal`, as are the loops' failures.
    */
  def run[F[_]](
      backend: Backend[F],
      commits: Commits[F],
      readModels: List[Backend.ReadModel],
      erasure: ErasureRunner[F],
      automations: List[Looped[F]],
      settings: Store.Settings,
      node: Backend.Node[F],
      tenure: TenureNumber,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Unit] =
    // A refusal ends a loop as a value, so the first one stops the others and waits until they ended. Raised by several
    // loops at once, it would come out as a composite failure, which nobody recognizes
    val running: F[Unit] =
      Stream
        .emits(erasing(erasure) :: readModels.map(catchingUp(commits, _, settings.batch)) ++ automations)
        .map: runner =>
          Stream.eval(
            runner.steps.use(loop(backend, runner, _, settings, signal)).attemptNarrow[Defect.Replaced]
          )
        .parJoinUnbounded
        .head
        .compile
        .lastOrError
        .rethrow

    def held(lock: Backend.RunnerLock[F]): F[Unit] =
      signal(Signal.Runner.LockTaken(node.id)) *> F.race(running, lock.lost) *> signal(Signal.Runner.LockLost(node.id))

    // A node that can't ask stands by as one that is refused
    val asking: Resource[F, Option[Backend.RunnerLock[F]]] = node.runnerLock(tenure).handleError(_ => None)

    // Neither asking for the lock nor holding it is a write, so only this finds out that the store was taken over
    val turn: F[Unit] = asking
      .use(lock => Tenured.confirm(backend) *> lock.traverse(held))
      .flatMap(ended => F.sleep(settings.standby).whenA(ended.isEmpty))

    turn.foreverM[Unit].recover { case _: Defect.Replaced => () }

  /** What a loop runs: the runner it reports as, whose registration records its failures, its `steps`, each of them one
    * towards the head, true if it found nothing to do, and where an `error` of a step failed it. The steps may start
    * something that goes on after them, until the resource is released.
    */
  final private[grimm] case class Looped[F[_]](
      runner: RunnerId,
      steps: Resource[F, F[Boolean]],
      failedAt: Throwable => F[Position]
  )

  /** The runner of `readModel`, which catches it up through `commits` in steps of at most `batch` events. */
  private def catchingUp[F[_]](commits: Commits[F], readModel: Backend.ReadModel, batch: Int)(using
      F: MonadThrow[F]
  ): Looped[F] =
    Looped(
      RunnerId.ReadModel(readModel.id),
      Resource.pure(commits.stepTowardsHead(readModel, batch)),
      failedAt(commits, readModel, _)
    )

  /** The erasure runner, which erases one erasure event per step. */
  private def erasing[F[_]](erasure: ErasureRunner[F]): Looped[F] =
    Looped(erasure.id, Resource.pure(erasure.step), erasure.failedAt)

  /** Records `failure` for the runner `id` in the registry, keeping its checkpoint: lost if the registration changed
    * meanwhile, as a stale failure never sticks to a checkpoint that moved on, or if recording it fails. The next
    * failure is recorded again.
    */
  private def fail[F[_]](backend: Backend[F], id: RunnerId, failure: Backend.Failure)(using F: MonadThrow[F]): F[Unit] =
    Tenured.unlessReplaced(
      backend.registry.flatMap(Registry.fail(_, id, failure).traverse_(_.on(backend))),
      failed = ()
    )

  /** Clears the failure recorded for the runner `id` in the registry, if any, keeping its checkpoint. If the
    * registration changed meanwhile, such as by a pause that began, this looks again, as nothing else clears it before
    * the checkpoint next advances. A failure that can't be cleared stays until then.
    */
  private def recover[F[_]](backend: Backend[F], id: RunnerId)(using F: MonadThrow[F]): F[Unit] =
    val cleared = backend.registry.flatMap(Registry.recover(_, id).forallM(_.on(backend)))
    Tenured.unlessReplaced(cleared.iterateUntil(identity).void, failed = ())

  /** Takes `runner`'s steps, as `step` does one, for as long as they find something to do, and waits
    * [[Store.Settings.poll]] once one finds nothing. A failing step records its failure with a swap on the runner's
    * registration in `backend`, reports that it backs off, and waits for its backoff before it tries again. The first
    * step that succeeds after one failed clears the failure with another, even if it had nothing to do, and reports
    * that the runner resumed.
    *
    * Ends as a [[Defect.Replaced]] if the store was taken over. What a step only reads isn't refused then, but may be
    * gone, so a failing step first asks with a transaction that does nothing.
    */
  private def loop[F[_]](
      backend: Backend[F],
      runner: Looped[F],
      step: F[Boolean],
      settings: Store.Settings,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Nothing] =
    def from(failures: Int): F[Nothing] =
      step.attempt.flatMap:
        case Right(idle) =>
          (recover(backend, runner.runner) *> signal(Signal.Runner.Resumed(runner.runner)))
            .whenA(failures > 0) *>
            F.sleep(settings.poll).whenA(idle) *> from(failures = 0)
        case Left(error) =>
          val retryIn = settings.backoff.after(failures + 1)
          val exception = exceptionOf(error)
          // Reported before it is recorded, so no node sees a failure its signal hasn't announced. A failure whose
          // position can't be read isn't recorded, but reported all the same
          Tenured.confirm(backend) *> runner
            .failedAt(error)
            .attempt
            .map(_.toOption)
            .flatTap(position => signal(Signal.Runner.BackingOff(runner.runner, position, exception, retryIn)))
            .flatMap(
              _.traverse_(position => fail(backend, runner.runner, Backend.Failure(position, exception)))
            ) *>
            F.sleep(retryIn) *> from(failures + 1)
    from(failures = 0)

  /** Where `readModel`'s runner failed with `error`: a fold at the event it names, and anything else at the checkpoint.
    */
  private def failedAt[F[_]](commits: Commits[F], readModel: Backend.ReadModel, error: Throwable)(using
      F: MonadThrow[F]
  ): F[Position] =
    error match
      case Defect.Unfoldable(_, position, _) => F.pure(position)
      case _                                 => commits.checkpoint(readModel)

  /** The class of what failed a runner or an event: what a fold's handler or a column threw, if anything did, what
    * failed erasing an erasure event, what an automation's declaration threw, what a port's handler raised, else
    * `error`'s own. Never its message, which may hold personal data.
    */
  private[store] def exceptionOf(error: Throwable): String =
    error match
      case unfoldable: Defect.Unfoldable  => unfoldable.cause.getOrElse(unfoldable).getClass.getName
      case ErasureRunner.Failed(_, cause) => cause.getClass.getName
      case unreactable: Unreactable       => unreactable.cause.getClass.getName
      case unanswered: Unanswered         => unanswered.cause.getClass.getName
      case _                              => error.getClass.getName

  /** The events `query` selects after `after`, those appended later too, in order, looking for new ones every `poll`.
    * Each read goes up to a head, after which no event ever appears at or below it, so a follower skips nothing.
    */
  def follow[F[_]](backend: Backend[F], query: Query, after: Position, poll: FiniteDuration)(using
      F: Temporal[F]
  ): Stream[F, StoredEvent] =
    Stream
      .eval(backend.head)
      .flatMap: head =>
        if head <= after then Stream.sleep_[F](poll) ++ follow(backend, query, after, poll)
        else backend.read(query, after, head) ++ follow(backend, query, head, poll)

  /** The checkpoint of the read model version `id` in the registry, if it is registered. */
  def checkpoint[F[_]](backend: Backend[F], id: io.taig.grimm.ReadModel.Id)(using
      F: MonadThrow[F]
  ): F[Option[Position]] =
    backend.registry.map(_.get(RunnerId.ReadModel(id)).map(_.checkpoint))
