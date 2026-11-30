package io.taig.grimm.store

import cats.MonadThrow
import cats.effect.Temporal
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Position
import io.taig.grimm.Query

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** What runs a store's runners: the runner lock that decides which node runs them, a loop per async read model that
  * catches it up, step by step, each step one commit of at most a batch of events and the checkpoint they move, and a
  * loop that runs the erasure runner. All of it polls: nothing tells a runner that an event was appended.
  */
private[grimm] object Runners:
  /** Runs `readModels`' loops and `erasure`'s for as long as `node` holds the runner lock, renewing it three times per
    * lease, and stands by while another node holds it, trying to take it as often. Never ends: cancelling it stops the
    * loops.
    *
    * Losing the lock, because a renewal found another holder or failed, stops the loops and goes back to standing by.
    * The checkpoints keep a node that lost the lock without noticing yet from folding anything twice.
    */
  def run[F[_]](
      backend: Backend[F],
      readModels: List[Backend.ReadModel],
      erasure: ErasureRunner[F],
      settings: Store.Settings,
      node: UUID
  )(using F: Temporal[F]): F[Nothing] =
    val renewal = settings.lease / 3
    val take = backend.takeRunnerLock(node, settings.lease).handleError(_ => false)

    def held: F[Unit] = F.sleep(renewal) *> take.flatMap(renewed => if renewed then held else F.unit)

    val running: F[Unit] =
      Stream
        .emits(loop(erasure.step, erasure.fail, settings) :: readModels.map(loop(backend, _, settings)))
        .map(Stream.eval)
        .parJoinUnbounded
        .compile
        .drain *> F.never[Unit]

    def standby: F[Nothing] =
      take.flatMap(taken => if taken then F.race(running, held).void else F.sleep(renewal)).flatMap(_ => standby)

    standby

  /** Catches `readModel` up whenever events came after its checkpoint, as [[loop]] does. */
  private def loop[F[_]](backend: Backend[F], readModel: Backend.ReadModel, settings: Store.Settings)(using
      F: Temporal[F]
  ): F[Nothing] = loop(step(backend, readModel, settings.batch), fail(backend, readModel, _), settings)

  /** Runs `step` again and again, and waits [[Store.Settings.poll]] whenever it found nothing to do. A failing step
    * records its failure with `fail` and waits for its backoff before it tries again.
    */
  private def loop[F[_]](step: F[Boolean], fail: Throwable => F[Unit], settings: Store.Settings)(using
      F: Temporal[F]
  ): F[Nothing] =
    def from(failures: Int): F[Nothing] =
      step.attempt.flatMap:
        case Right(idle) => F.sleep(settings.poll).whenA(idle) *> from(failures = 0)
        case Left(error) => fail(error) *> F.sleep(settings.backoff.after(failures + 1)) *> from(failures + 1)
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

  /** Records `error` for `readModel` through [[Backend.fail]]: a fold that failed at the event it names, with the class
    * of what its handler or a column threw, if anything did, and anything else at the checkpoint. A failure to record
    * it is left for the next one.
    */
  private def fail[F[_]](backend: Backend[F], readModel: Backend.ReadModel, error: Throwable)(using
      F: MonadThrow[F]
  ): F[Unit] =
    val failure = error match
      case unfoldable @ Defect.Unfoldable(_, position, _) =>
        F.pure(Backend.Failure(position, unfoldable.cause.getOrElse(unfoldable).getClass.getName))
      case _ => checkpointOf(backend, readModel).map(Backend.Failure(_, error.getClass.getName))
    failure.flatMap(backend.fail(readModel.id, _)).voidError

  /** Catches `readModel` up to `upTo` in steps of at most `batch` events, from its checkpoint. A step that finds the
    * checkpoint moved by another catch-up goes on from where that one left it.
    */
  def catchUp[F[_]](backend: Backend[F], readModel: Backend.ReadModel, upTo: Position, batch: Int)(using
      F: MonadThrow[F]
  ): F[Unit] =
    def from(checkpoint: Position): F[Unit] =
      if checkpoint >= upTo then F.unit
      else
        backend
          .catchUp(readModel, checkpoint, upTo, batch)
          .flatMap:
            case Some(reached) => from(reached)
            case None          => catchUp(backend, readModel, upTo, batch)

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
