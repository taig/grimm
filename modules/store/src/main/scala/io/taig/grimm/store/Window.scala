package io.taig.grimm.store

import cats.effect.Async
import cats.effect.Outcome
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.concurrent.SignallingRef

import java.time.Instant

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
  /** Raises what failed the runner since this was last asked for, if anything did. */
  private val failing: F[Unit] =
    state.modify(state => (state.copy(failed = None), state.failed)).flatMap(_.traverse_(F.raiseError[Unit]))

  /** Waits for a free place, and starts there what `next` finds, given the keys of what runs already, which it never
    * answers with. If it finds nothing to start, it says when the next thing it knows of falls due, and this what to
    * rest until: that, or the end of anything that runs, as there may be something to start then, or to raise.
    */
  def step(next: Set[K] => F[Window.Next[F, K]]): F[Option[Rest[F]]] =
    val stepped = for
      _ <- state.waitUntil(state => state.failed.isDefined || state.running.size < concurrency)
      // Before it raises what failed, so that whatever ends from here on, or fails, ends the rest
      before <- state.get
      _ <- failing
      rest <- next(before.running).flatMap:
        case Window.Next.Nothing(due) =>
          val stirred = Option.when(before.running.nonEmpty)(state.waitUntil(_.ended != before.ended))
          F.pure(Some(Rest(due, stirred)))
        case Window.Next.Work(key, work) =>
          val ended = state.waitUntil(state => state.failed.isDefined || !state.running(key))
          start(key, work) *> (ended *> failing).whenA(before.failedLast).as(None)
      _ <- state.update(_.copy(failedLast = false)).whenA(before.failedLast)
    yield rest
    stepped.onError(_ => state.update(_.copy(failedLast = true)))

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
  /** What a runner that has a place free finds to start in it. */
  enum Next[F[_], K]:
    /** Something known by `key`, and the `work` there is to do for it. */
    case Work(key: K, work: F[Unit])

    /** Nothing before it is `due`, if the runner knows of something that will be. */
    case Nothing(due: Option[Instant])

  /** What is `running`, by its key, how much has `ended` so far, what `failed` the runner since it was last raised, and
    * whether the runner `failedLast`, so that it is doubtful that it gets anything done.
    */
  final private case class State[K](running: Set[K], ended: Long, failed: Option[Throwable], failedLast: Boolean):
    def started(key: K): State[K] = copy(running = running + key)

    def ended(key: K, failed: Option[Throwable]): State[K] =
      copy(running = running - key, ended = ended + 1, failed = this.failed.orElse(failed))

  /** A window of `concurrency` places, for as long as the resource is in use. Once it is released, whatever runs in it
    * is canceled and has ended.
    */
  def apply[F[_], K](concurrency: Int)(using F: Async[F]): Resource[F, Window[F, K]] =
    (
      Resource.eval(SignallingRef.of[F, State[K]](State(Set.empty, ended = 0, failed = None, failedLast = false))),
      Supervisor[F](await = false)
    ).mapN(new Window(concurrency, _, _))
