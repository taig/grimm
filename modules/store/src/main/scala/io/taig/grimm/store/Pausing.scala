package io.taig.grimm.store

import cats.effect.Concurrent
import cats.effect.Ref
import cats.effect.std.Mutex
import cats.syntax.all.*
import io.taig.grimm.Port

import java.time.Instant

/** The pauses of the runner `runner`, whose port may ask to be left alone (ADR 0069). Until such a pause is over, the
  * runner starts nothing, and this calls its port for nothing that it started before.
  *
  * The registry keeps the pause, so it outlives the process, and every node sees it. What an answer or a refusal does
  * to it is decided by the pause there was when the call began: those that are refused at once lengthen it once, and an
  * answer to a call from before a pause doesn't end it.
  *
  * @param paused
  *   until when the runner pauses, as this last wrote it. Whoever reads or writes it holds the `writing` lock, so no
  *   call slips through while a pause is being written
  */
final private[store] class Pausing[F[_]] private (
    backend: Backend[F],
    runner: RunnerId.Attempting,
    now: F[Instant],
    signal: Signal => F[Unit],
    writing: Mutex[F],
    paused: Ref[F, Option[Instant]]
)(using F: Concurrent[F]):
  /** One attempt at something the runner started while `pauseBefore` was its last pause. `handle` is given what each
    * call of the port has to go through: it isn't made if the runner pauses by now, and if the port answers it, that
    * ends `pauseBefore`.
    */
  def attempt[A](pauseBefore: Option[Backend.Pause])(handle: (F[Any] => F[Any]) => F[A]): F[A] =
    F.ref(false)
      .flatMap: answered =>
        handle(call => unlessPaused *> call <* answered.set(true)).attempt
          .flatTap(_ => answered.get.flatMap(resume(pauseBefore).whenA(_)))
          .rethrow

  /** Until when the runner pauses, if `cause` says that its port asked for that. It is what a call was answered with
    * that an [[attempt]] made which began while `pauseBefore` was the runner's last pause.
    */
  def refused(pauseBefore: Option[Backend.Pause], cause: Throwable): F[Option[Instant]] = cause match
    case Port.NotNow(until) =>
      writing.lock.surround:
        for
          at <- now
          registration <- change(Registry.refused(_, pauseBefore, until, at)): registration =>
            registration.pause.traverse_(pause => signal(Signal.Runner.Paused(runner, pause.until)))
          until = registration.pause.map(_.until)
          _ <- paused.set(until)
        yield until
    case Pausing.Uncalled(until) => F.pure(Some(until))
    case _                       => F.pure(None)

  /** Raises an [[Pausing.Uncalled]] if the runner pauses by now. */
  private val unlessPaused: F[Unit] =
    writing.lock.surround:
      (paused.get, now).flatMapN: (until, at) =>
        until.filter(_.isAfter(at)).traverse_(until => F.raiseError(Pausing.Uncalled(until)))

  /** Ends `pauseBefore`, unless it isn't the runner's pause anymore. Then the one that is has lasted without an answer
    * only since now. This asks for the registration only if there may be a pause.
    */
  private def resume(pauseBefore: Option[Backend.Pause]): F[Unit] =
    def answered(at: Instant): F[Unit] =
      change(Registry.answered(_, pauseBefore, at)): registration =>
        signal(Signal.Runner.Unpaused(runner)).whenA(registration.pause.isEmpty)
      .flatMap(registration => paused.set(registration.pause.map(_.until)))
    writing.lock.surround:
      (paused.get, now).flatMapN((until, at) => answered(at).whenA(pauseBefore.isDefined || until.isDefined))

  /** Changes the runner's registration to what `next` makes of it, and then does what comes `afterwards`, unless
    * nothing changed. If another writer changed the registration meanwhile, such as the runner, which moves its
    * checkpoint, this starts over from there.
    */
  private def change(next: Backend.Registration => Backend.Registration)(
      afterwards: Backend.Registration => F[Unit]
  ): F[Backend.Registration] =
    Registry
      .registration(backend, runner)
      .flatMap: before =>
        val after = next(before)
        if after == before then F.pure(after)
        else
          // Once it is written, nothing keeps it from being reported
          F.uncancelable: poll =>
            poll(Registry.Swap(runner, Some(before), Some(after)).on(backend))
              .flatTap(afterwards(after).whenA(_))
          .flatMap(if _ then F.pure(after) else change(next)(afterwards))

private[store] object Pausing:
  /** The pauses of `runner`, whose registration `backend` keeps. */
  def apply[F[_]](backend: Backend[F], runner: RunnerId.Attempting, now: F[Instant], signal: Signal => F[Unit])(using
      F: Concurrent[F]
  ): F[Pausing[F]] =
    (Mutex[F], F.ref(Option.empty[Instant])).mapN(new Pausing(backend, runner, now, signal, _, _))

  /** What calls a port raises in its place, as the runner pauses `until` a time since it started what the call is for.
    */
  final private case class Uncalled(until: Instant) extends RuntimeException(s"The runner pauses until $until")
