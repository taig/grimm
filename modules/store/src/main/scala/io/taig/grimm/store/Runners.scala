package io.taig.grimm.store

import cats.MonadThrow
import cats.effect.Temporal
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What runs a store's runners: the runner lock that decides which node runs them, and a loop per async read model that
  * catches it up, step by step, each step one commit of at most a batch of events and the checkpoint they move. All of
  * it polls: nothing tells a runner that an event was appended.
  */
private[grimm] object Runners:
  /** Runs `readModels`' loops for as long as `node` holds the runner lock, renewing it three times per lease, and
    * stands by while another node holds it, trying to take it as often. Never ends: cancelling it stops the loops.
    *
    * Losing the lock, because a renewal found another holder or failed, stops the loops and goes back to standing by.
    * The checkpoints keep a node that lost the lock without noticing yet from folding anything twice. Taking and losing
    * the lock are reported to `signal`, as are the loops' failures.
    */
  def run[F[_]](
      backend: Backend[F],
      readModels: List[Backend.ReadModel],
      settings: Store.Settings,
      node: UUID,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Nothing] =
    val renewal = settings.lease / 3
    val take = backend.takeRunnerLock(node, settings.lease).handleError(_ => false)

    def held: F[Unit] =
      F.sleep(renewal) *> take.flatMap(renewed => if renewed then held else signal(Signal.Runner.LockLost(node)))

    val running: F[Unit] =
      Stream
        .emits(readModels)
        .map(readModel => Stream.eval(loop(backend, readModel, settings, signal)))
        .parJoinUnbounded
        .compile
        .drain *> F.never[Unit]

    def standby: F[Nothing] =
      take
        .flatMap: taken =>
          if taken then signal(Signal.Runner.LockTaken(node)) *> F.race(running, held).void else F.sleep(renewal)
        .flatMap(_ => standby)

    standby

  /** Catches `readModel` up whenever events came after its checkpoint, and waits [[Store.Settings.poll]] once it is at
    * the head. A failing step records its failure, reports that it backs off, and waits for its backoff before it tries
    * again. The first step that succeeds after one failed clears the failure, even if it had no event to fold, and
    * reports that the runner resumed.
    */
  private def loop[F[_]](
      backend: Backend[F],
      readModel: Backend.ReadModel,
      settings: Store.Settings,
      signal: Signal => F[Unit]
  )(using F: Temporal[F]): F[Nothing] =
    def from(failures: Int): F[Nothing] =
      step(backend, readModel, settings.batch).attempt.flatMap:
        case Right(idle) =>
          // A failure that can't be cleared stays until the checkpoint next advances
          (backend.recover(readModel.id).voidError *> signal(Signal.Runner.Resumed(readModel.id)))
            .whenA(failures > 0) *>
            F.sleep(settings.poll).whenA(idle) *> from(failures = 0)
        case Left(error) =>
          val retryIn = settings.backoff.after(failures + 1)
          val exception = exceptionOf(error)
          // Reported before it is recorded, so no node sees a failure its signal hasn't announced. A failure whose
          // position can't be read isn't recorded, but reported all the same
          failedAt(backend, readModel, error).attempt
            .map(_.toOption)
            .flatTap(position => signal(Signal.Runner.BackingOff(readModel.id, position, exception, retryIn)))
            .flatMap(
              _.traverse_(position => backend.fail(readModel.id, Backend.Failure(position, exception)).voidError)
            ) *>
            F.sleep(retryIn) *> from(failures + 1)
    from(failures = 0)

  /** One step of catching `readModel` up to the head: true if it is there, so there is nothing to do for now. */
  private def step[F[_]](backend: Backend[F], readModel: Backend.ReadModel, batch: Int)(using
      F: MonadThrow[F]
  ): F[Boolean] =
    for
      head <- backend.head
      checkpoint <- checkpointOf(backend, readModel)
      // A step that finds the checkpoint moved by another catch-up isn't idle: the next one goes on from there
      reached <- if checkpoint >= head then F.pure(Some(head)) else backend.catchUp(readModel, checkpoint, head, batch)
    yield reached.contains(head)

  /** Where `readModel`'s runner failed with `error`: a fold at the event it names, and anything else at the checkpoint.
    */
  private def failedAt[F[_]](backend: Backend[F], readModel: Backend.ReadModel, error: Throwable)(using
      F: MonadThrow[F]
  ): F[Position] =
    error match
      case Defect.Unfoldable(_, position, _) => F.pure(position)
      case _                                 => checkpointOf(backend, readModel)

  /** The class of what failed a runner: what a fold's handler or a column threw, if anything did, else `error`'s own.
    * Never its message, which may hold personal data.
    */
  private def exceptionOf(error: Throwable): String =
    error match
      case unfoldable: Defect.Unfoldable => unfoldable.cause.getOrElse(unfoldable).getClass.getName
      case _                             => error.getClass.getName

  /** Catches `readModel` up to `upTo` in steps of at most `batch` events, from its checkpoint, handing `progress` where
    * each step moved the checkpoint to. A step that finds the checkpoint moved by another catch-up goes on from where
    * that one left it.
    */
  def catchUp[F[_]](
      backend: Backend[F],
      readModel: Backend.ReadModel,
      upTo: Position,
      batch: Int,
      progress: Position => F[Unit]
  )(using F: MonadThrow[F]): F[Unit] =
    def from(checkpoint: Position): F[Unit] =
      if checkpoint >= upTo then F.unit
      else
        backend
          .catchUp(readModel, checkpoint, upTo, batch)
          .flatMap:
            case Some(reached) => progress(reached) *> from(reached)
            case None          => catchUp(backend, readModel, upTo, batch, progress)

    checkpointOf(backend, readModel).flatMap(from)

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

  /** The checkpoint of `readModel`'s version, which acquiring the store registered. */
  private def checkpointOf[F[_]](backend: Backend[F], readModel: Backend.ReadModel)(using
      F: MonadThrow[F]
  ): F[Position] =
    backend
      .checkpoint(readModel.id)
      .flatMap(_.liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered")))
