package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Outcome
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.concurrent.SignallingRef

/** The concurrency window of a runner: what it handles at once, each in a fiber of its own and known by a key `K`, and
  * never more than `concurrency`. One step of the runner fills one place of it and doesn't wait for what it started, so
  * something slow holds up nothing but its own place.
  *
  * What a fiber raises fails the runner, not what it handled: the next step raises it. The one after that waits for
  * what it starts, until something ended well again, so a runner that keeps failing backs off ever longer, and doesn't
  * begin with everything at once.
  *
  * Only one step is taken at a time.
  */
final private[store] class Window[F[_], K] private (
    concurrency: Int,
    state: SignallingRef[F, Window.State[K]],
    supervisor: Supervisor[F]
)(using F: Async[F]):
  /** Waits for a free place, and starts there what `next` finds, given the keys of what runs already, which it never
    * answers with. True if it found nothing, so there is nothing to start for now.
    */
  def step(next: Set[K] => F[Option[(K, F[Unit])]]): F[Boolean] =
    val stepped = for
      _ <- state.waitUntil(state => state.failed.isDefined || state.running.size < concurrency)
      _ <- failing
      before <- state.get
      found <- next(before.running)
      _ <- found.traverse_ : (key, work) =>
        start(key, work) *>
          (state.waitUntil(state => state.failed.isDefined || !state.running(key)) *> failing).whenA(before.doubtful)
      _ <- state.update(_.copy(doubtful = false)).whenA(before.doubtful)
    yield found.isEmpty
    stepped.onError(_ => state.update(_.copy(doubtful = true)))

  /** Waits until nothing runs, and raises what failed the runner, if anything did. */
  val settled: F[Unit] = state.waitUntil(_.running.isEmpty) *> failing

  /** Raises what failed the runner since this was last asked for, if anything did. */
  private def failing: F[Unit] =
    state.modify(state => (state.copy(failed = None), state.failed)).flatMap(_.traverse_(F.raiseError[Unit]))

  private def start(key: K, work: F[Unit]): F[Unit] =
    val ending = F.guaranteeCase(work): outcome =>
      state.update(
        _.ended(
          key,
          outcome match
            case Outcome.Succeeded(_)   => None
            case Outcome.Errored(error) => Some(error)
            // Nothing of Grimm's cancels it while the window is open
            case Outcome.Canceled() => Some(IllegalStateException("What a runner handled canceled itself"))
        )
      )
    state.update(_.started(key)) *> supervisor.supervise(ending).void

private[store] object Window:
  /** What is `running`, by its key, what `failed` the runner since it was last raised, and whether the runner failed
    * last, so it is `doubtful` that it gets anything done.
    */
  final private case class State[K](running: Set[K], failed: Option[Throwable], doubtful: Boolean):
    def started(key: K): State[K] = copy(running = running + key)

    def ended(key: K, failed: Option[Throwable]): State[K] =
      copy(running = running - key, failed = this.failed.orElse(failed))

  /** A window of `concurrency` places, for as long as the resource is in use. Once it is released, whatever runs in it
    * is canceled and has ended.
    */
  def apply[F[_], K](concurrency: Int)(using F: Async[F]): Resource[F, Window[F, K]] =
    (
      Resource.eval(SignallingRef.of[F, State[K]](State(Set.empty, failed = None, doubtful = false))),
      Supervisor[F](await = false)
    ).mapN(new Window(concurrency, _, _))
