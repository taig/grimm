package io.taig.grimm.store

import cats.MonadThrow
import cats.effect.Resource
import cats.effect.Temporal
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Unreactable

import java.time.Instant

/** What runs a store's runners: the runner lock that decides which node runs them, a loop per async read model that
  * catches it up, step by step, each step one commit of at most a batch of events and the checkpoint they move, a loop
  * that runs the erasure runner, and a loop per automation and per job, each step one event or row. A loop that finds
  * nothing to do rests, and asks the store for nothing until something wakes it (ADR 0067).
  */
private[grimm] object Runners:
  /** Runs the loops of `readModels`, which catch up through `commits`, of `erasure`, and those `attempting` what the
    * automations and the jobs handle, for as long as `node` holds the runner lock of the tenure numbered `tenure`, and
    * stands by while another node does, asking for it every [[Store.Settings.standby]]. Canceling it stops the loops,
    * and then gives the lock up.
    *
    * It ends on its own only once another application version took the store over, which every write of `backend` is
    * refused for from then on: whatever finds that out first, a loop or an ask for the lock, stops all of them for
    * good.
    *
    * Losing the lock, which a node does along with its connection to the store, stops the loops, and it asks for the
    * lock again. So does no longer hearing of appends, which comes of the same. A loop that the store doesn't answer is
    * left behind after [[Patience.limit]]. It takes no further step, but what it asked last may still be done. The
    * checkpoints keep that, and a node that lost the lock without noticing yet, from folding anything twice. Taking and
    * losing the lock are reported to `signal`, as are the loops' failures.
    */
  def run[F[_]](
      backend: Backend[F],
      commits: Commits[F],
      readModels: List[Backend.ReadModel],
      erasure: ErasureRunner[F],
      attempting: List[Looped[F]],
      settings: Store.Settings,
      node: Backend.Node[F],
      tenure: TenureNumber,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Unit] =
    // A refusal ends a loop as a value, so the first one stops the others and waits until they ended. Raised by several
    // loops at once, it would come out as a composite failure, which nobody recognizes
    def running(waking: Waking[F]): F[Unit] =
      Stream
        .emits(erasing(erasure) :: readModels.map(catchingUp(commits, _, settings.batch)) ++ attempting)
        .map: runner =>
          Stream.eval(
            runner.steps.use(loop(backend, runner, _, waking, settings, signal)).attemptNarrow[Defect.Replaced]
          )
        .parJoinUnbounded
        .head
        .compile
        .lastOrError
        .rethrow

    def held(lock: Backend.RunnerLock[F]): F[Unit] =
      signal(Signal.Runner.LockTaken(node.id)) *>
        Waking[F].flatMap: waking =>
          F.race(Patience.canceling(running(waking)), F.race(lock.lost, waking.hearing(node).voidError))
        *> signal(Signal.Runner.LockLost(node.id))

    // A node that can't ask stands by as one that is refused
    val asking: Resource[F, Option[Backend.RunnerLock[F]]] = node.runnerLock(tenure).handleError(_ => None)

    // Neither asking for the lock nor holding it is a write, so only this finds out that the store was taken over
    val turn: F[Unit] = asking
      .use(lock => Tenured.confirm(backend) *> lock.traverse(held))
      .flatMap(ended => F.sleep(settings.standby).whenA(ended.isEmpty))

    turn.foreverM[Unit].recover { case _: Defect.Replaced => () }

  /** One step of a runner towards the head, which says what to rest until if it found nothing to do. It is given
    * whether the runner is `failing`: no step succeeded since one failed. As one that succeeds ends that, a step that
    * starts something which goes on after it has to wait for it then.
    */
  type Step[F[_]] = (failing: Boolean) => F[Option[Rest[F]]]

  /** What a loop runs: the runner it reports as, whose registration records its failures, its `steps`, and where an
    * `error` of a step failed it. The steps may start something that goes on after them, until the resource is
    * released.
    */
  final private[grimm] case class Looped[F[_]](
      runner: RunnerId,
      steps: Resource[F, Step[F]],
      failedAt: Throwable => F[Position]
  )

  /** The runner of `readModel`, which catches it up through `commits` in steps of at most `batch` events. */
  private def catchingUp[F[_]](commits: Commits[F], readModel: Backend.ReadModel, batch: Int)(using
      F: Temporal[F]
  ): Looped[F] =
    Looped(
      RunnerId.ReadModel(readModel.id),
      Resource.pure(_ => commits.stepTowardsHead(readModel, batch).map(Option.when(_)(Rest.untilAppended))),
      failedAt(commits, readModel, _)
    )

  /** The erasure runner, which erases one erasure event per step. */
  private def erasing[F[_]](erasure: ErasureRunner[F])(using F: Temporal[F]): Looped[F] =
    Looped(erasure.id, Resource.pure(_ => erasure.step.map(Option.when(_)(Rest.untilAppended))), erasure.failedAt)

  /** Records `failure` for the runner `id` in the registry, keeping its checkpoint: true if it did. It is lost if the
    * registration changed meanwhile, as a stale failure never sticks to a checkpoint that moved on, or if recording it
    * fails. The next failure is recorded again.
    */
  private def fail[F[_]](backend: Backend[F], id: RunnerId, failure: Backend.Failure)(using
      F: MonadThrow[F]
  ): F[Boolean] =
    Tenured.unlessReplaced(
      backend.registry.flatMap(Registry.fail(_, id, failure).existsM(_.on(backend))),
      failed = false
    )

  /** Clears the failure recorded for the runner `id` in the registry, if any, keeping its checkpoint. If the
    * registration changed meanwhile, such as by a pause that began, this looks again, as nothing else may ever clear
    * it. It fails if the store does.
    */
  private[store] def recover[F[_]](backend: Backend[F], id: RunnerId)(using F: MonadThrow[F]): F[Unit] =
    swapping(backend)(Registry.recover(_, id))

  /** Records that the runner `id` took a step after it failed, as [[Registry.resume]] says, just as [[recover]] does.
    */
  private def resume[F[_]](backend: Backend[F], id: RunnerId)(using F: MonadThrow[F]): F[Unit] =
    swapping(backend)(Registry.resume(_, id))

  /** Makes the swap that `next` makes of the registry, if any, and looks again as long as another one came first. */
  private def swapping[F[_]](backend: Backend[F])(
      next: Map[RunnerId, Backend.Registration] => Option[Registry.Swap]
  )(using F: MonadThrow[F]): F[Unit] =
    backend.registry.flatMap(next(_).forallM(_.on(backend))).iterateUntil(identity).void

  /** Takes `runner`'s steps, as `step` does one, for as long as they find something to do, and rests once one finds
    * nothing, until `waking` or what the step says wakes it. A failing step records its failure with a swap on the
    * runner's registration in `backend`, reports that it backs off, and waits for its backoff before it tries again.
    * The first step that succeeds after one failed ends that with another, even if it had nothing to do, and reports
    * that the runner resumed. So does the first one of all if a failure is recorded already, which another node left,
    * or this one before it lost the runner lock. What becomes of the failure then is up to [[Registry.resume]].
    *
    * Ends as a [[Defect.Replaced]] if the store was taken over. What a step only reads isn't refused then, but may be
    * gone, so a failing step first asks with a transaction that does nothing.
    */
  private def loop[F[_]](
      backend: Backend[F],
      runner: Looped[F],
      step: Step[F],
      waking: Waking[F],
      settings: Store.Settings,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Nothing] =
    /** Goes on after the last steps failed as `failing` says, if they did. */
    def from(failing: Option[Failing]): F[Nothing] =
      // A failure that can't be cleared is the store's again
      val stepping = step(failing.isDefined) <* resume(backend, runner.runner).whenA(failing.isDefined)
      (waking.heard, stepping.attempt).flatMapN:
        case (heard, Right(rest)) =>
          signal(Signal.Runner.Resumed(runner.runner)).whenA(failing.isDefined) *>
            rest.traverse_(waking.rest(_, heard)) *> from(failing = None)
        case (_, Left(error)) => failed(error, failing)

    /** Backs off from `error`, which failed a step after others `before` it, if they did in a row. */
    def failed(error: Throwable, before: Option[Failing]): F[Nothing] =
      Time
        .now[F]
        .flatMap: at =>
          backOff(error, failures = before.fold(1)(_.times + 1), since = before.flatMap(_.unrecorded).getOrElse(at))

    /** Backs off from `error`, the last of `failures` in a row, of which the first one that isn't recorded was `since`
      * a time.
      */
    def backOff(error: Throwable, failures: Int, since: Instant): F[Nothing] =
      val retryIn = settings.backoff.after(failures)
      val exception = exceptionOf(error)
      // Reported before it is recorded, so no node sees a failure its signal hasn't announced. A failure whose
      // position can't be read isn't recorded, but reported all the same
      Tenured.confirm(backend) *> runner
        .failedAt(error)
        .attempt
        .map(_.toOption)
        .flatTap(position => signal(Signal.Runner.BackingOff(runner.runner, position, exception, retryIn)))
        .flatMap(_.existsM(position => fail(backend, runner.runner, Backend.Failure(since, position, exception))))
        .flatMap: recorded =>
          F.sleep(retryIn) *> from(Some(Failing(failures, unrecorded = Option.unless(recorded)(since))))

    Registry
      .registration(backend, runner.runner)
      .attempt
      .flatMap:
        _.fold(
          failed(_, before = None),
          registration => from(registration.failure.filterNot(_.resumed).as(Failing(times = 1, unrecorded = None)))
        )

  /** That a runner failed `times` times in a row.
    *
    * @param unrecorded
    *   when the first of those was that the registry doesn't know of, if the store couldn't record the last one
    */
  final private case class Failing(times: Int, unrecorded: Option[Instant])

  /** Where `readModel`'s runner failed with `error`: a fold at the event it names, and anything else at the checkpoint.
    */
  private def failedAt[F[_]](commits: Commits[F], readModel: Backend.ReadModel, error: Throwable)(using
      F: MonadThrow[F]
  ): F[Position] =
    error match
      case Defect.Unfoldable(_, position, _) => F.pure(position)
      case _                                 => commits.checkpoint(readModel)

  /** The class of what failed a runner, an event or a row: what a fold's handler or a column threw, if anything did,
    * what failed erasing an erasure event, what an automation's or a job's declaration threw, what a port's handler
    * raised, else `error`'s own. Never its message, which may hold personal data.
    */
  private[store] def exceptionOf(error: Throwable): String =
    error match
      case unfoldable: Defect.Unfoldable  => unfoldable.cause.getOrElse(unfoldable).getClass.getName
      case ErasureRunner.Failed(_, cause) => cause.getClass.getName
      case unreactable: Unreactable       => unreactable.cause.getClass.getName
      case unanswered: Unanswered         => unanswered.cause.getClass.getName
      case _                              => error.getClass.getName

  /** The events `query` selects after `after`, those appended later too, in order, resting as a runner does once it
    * read all of them, as `node` hears of new ones. It needs no runner lock. If that node is cut off from the store, it
    * connects again. Each read goes up to a head, after which no event ever appears at or below it, so a follower skips
    * nothing.
    */
  def follow[F[_]](backend: Backend[F], node: Backend.Node[F], query: Query, after: Position)(using
      F: Temporal[F]
  ): Stream[F, StoredEvent] =
    def from(waking: Waking[F], after: Position): Stream[F, StoredEvent] =
      Stream
        .eval((waking.heard, backend.head).tupled)
        .flatMap: (heard, head) =>
          if head <= after then Stream.exec(waking.rest(Rest.untilAppended, heard)) ++ from(waking, after)
          else backend.read(query, after, head) ++ from(waking, head)
    Stream.eval(Waking[F]).flatMap(waking => from(waking, after).concurrently(Stream.repeatEval(waking.hearing(node))))

  /** The checkpoint of the read model version `id` in the registry, if it is registered. */
  def checkpoint[F[_]](backend: Backend[F], id: io.taig.grimm.ReadModel.Id)(using
      F: MonadThrow[F]
  ): F[Option[Position]] =
    backend.registry.map(_.get(RunnerId.ReadModel(id)).map(_.checkpoint))
