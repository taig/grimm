package io.taig.grimm.store

import cats.MonadThrow
import cats.syntax.all.*
import io.taig.grimm.DateTime
import io.taig.grimm.Position

import java.time.Instant
import scala.concurrent.duration.*

/** Which swaps a store makes on its registry (ADR 0031): where a runner starts, which registrations are undeclared, and
  * how a runner advances, fails, recovers, pauses and is answered again. It decides from a registry read, and makes no
  * swap itself, so no backend decides any of it.
  */
private[store] object Registry:
  /** How long a runner pauses whose port names no time: a minute the first time it asks to be left alone, and twice as
    * long each time it asks again, up to half an hour (ADR 0069).
    */
  val pauses: Store.Settings.Doubling = Store.Settings.Doubling(initial = 1.minute, limit = 30.minutes)

  /** The registration of the runner `id` in the registry of `backend`, which acquiring the store made. */
  def registration[F[_]](backend: Backend[F], id: RunnerId)(using F: MonadThrow[F]): F[Backend.Registration] =
    backend.registry.flatMap(registered(_, id))

  /** The registration of the runner `id` in `registry`, as [[registration]] reads it. */
  def registered[F[_]](registry: Map[RunnerId, Backend.Registration], id: RunnerId)(using
      F: MonadThrow[F]
  ): F[Backend.Registration] = registry.get(id).liftTo[F](IllegalStateException(s"The runner $id isn't registered"))

  /** A swap on the registration of the runner `id` from `from` to `next`, as [[Backend.Transaction.swap]] makes it. */
  final case class Swap(id: RunnerId, from: Option[Backend.Registration], next: Option[Backend.Registration]):
    /** Makes this swap on `backend`, in a transaction of its own: true if it wrote. */
    def on[F[_]](backend: Backend[F]): F[Boolean] = backend.transaction(tryIn)

    /** Makes this swap in `transaction`, beside whatever else that does: true if it wrote. */
    def tryIn[F[_]](transaction: Backend.Transaction[F]): F[Boolean] = transaction.swap(id, from, next)

    /** Makes this swap in `transaction`, which nothing else that swaps runs beside, so it finds what it expects, and
      * fails if it doesn't.
      */
    def in[F[_]](transaction: Backend.TakingOver[F])(using F: MonadThrow[F]): F[Unit] =
      transaction
        .swap(id, from, next)
        .flatMap(F.raiseUnless(_)(IllegalStateException(s"The registration of $id changed during a takeover")))

  /** The insert of the erasure runner `erasure` at the start, unless `registry` has it, so it erases what it erases of
    * every erasure event from the first on. If `registry` has it past `again`, it is moved back there, so it erases
    * once more what it erased of the events after that.
    */
  def erasure(
      registry: Map[RunnerId, Backend.Registration],
      erasure: RunnerId.Erasure,
      again: Option[Position]
  ): Option[Swap] =
    registry.get(erasure) match
      case None => Some(Swap(erasure, from = None, Some(Backend.Registration(Position.start, failure = None))))
      case Some(registration) =>
        again.filter(_ < registration.checkpoint).map(again => advance(erasure, registration, again))

  /** The deletes of every registration in `registry` that isn't declared: an erasure runner other than `erasure`, which
    * erases something else, an automation that isn't among `automations`, so one declared again later starts at the
    * head, and a job that isn't among `jobs`.
    */
  def undeclared(
      registry: Map[RunnerId, Backend.Registration],
      erasure: RunnerId.Erasure,
      automations: List[String],
      jobs: List[String]
  ): List[Swap] =
    registry.toList.collect:
      case (id: RunnerId.Erasure, registration) if id != erasure =>
        Swap(id, Some(registration), next = None)
      case (id @ RunnerId.Automation(name), registration) if !automations.contains(name) =>
        Swap(id, Some(registration), next = None)
      case (id @ RunnerId.Job(name), registration) if !jobs.contains(name) =>
        Swap(id, Some(registration), next = None)

  /** The inserts of every automation among `automations` and every job among `jobs` that `registry` lacks. An
    * automation starts at `head`, so it reacts to what happens from now on. A job has no checkpoint, so its
    * registration says the start, and it begins with whatever is open. What is registered stays as it is, whatever
    * changed in its declaration.
    */
  def missing(
      registry: Map[RunnerId, Backend.Registration],
      automations: List[String],
      jobs: List[String],
      head: Position
  ): List[Swap] =
    (automations.map(RunnerId.Automation(_) -> head) ++ jobs.map(RunnerId.Job(_) -> Position.start))
      .filterNot((id, _) => registry.contains(id))
      .map((id, position) => Swap(id, from = None, Some(Backend.Registration(position, failure = None))))

  /** Moves the checkpoint of the runner `id` from where `registration` has it to `to`, which clears its failure. */
  def advance(id: RunnerId, registration: Backend.Registration, to: Position): Swap =
    Swap(id, Some(registration), Some(registration.copy(checkpoint = to, failure = None)))

  /** `registration` once the runner's port asked `at` a time to be left alone, `until` another one if it named it. It
    * did so for a call that began while `pauseBefore` was the runner's last pause.
    *
    * While the pause lasts, that call ran beside the one that began it. So it counts as the same refusal, and the
    * latest time that any of them names is the one that holds. A time that is over is as good as none.
    */
  def refused(
      registration: Backend.Registration,
      pauseBefore: Option[Backend.Pause],
      until: Option[Instant],
      at: Instant
  ): Backend.Registration =
    val named = until.map(until => DateTime.truncated(List(until, DateTime.latest).min)).filter(_.isAfter(at))
    val pause = registration.pause match
      case Some(pause) if pause.lasts(at) => pause.copy(until = (pause.until :: named.toList).max)
      case over                           =>
        val refusals = over.fold(1)(pause => if pauseBefore.contains(pause) then pause.refusals + 1 else pause.refusals)
        Backend.Pause(named.getOrElse(at.plusNanos(pauses.after(refusals).toNanos)), refusals)
    val began = registration.pause.filter(_.lasts(at)).fold(at)(_.until)
    val longer = java.time.Duration.between(began, pause.until)
    registration.copy(pause = Some(pause), pausedFor = registration.pausedFor.plus(longer))

  /** `registration` once the runner's port answered a call that began while `pauseBefore` was the runner's last pause.
    * It ends that pause, and no other one: one that began since was asked for after this call was made.
    */
  def answered(registration: Backend.Registration, pauseBefore: Option[Backend.Pause]): Backend.Registration =
    registration.copy(pause = registration.pause.filterNot(pauseBefore.contains))

  /** Records `failure` for the runner `id`, keeping its checkpoint where `registry` has it, if it is registered. */
  def fail(registry: Map[RunnerId, Backend.Registration], id: RunnerId, failure: Backend.Failure): Option[Swap] =
    registry
      .get(id)
      .map(registration => Swap(id, Some(registration), Some(registration.copy(failure = Some(failure)))))

  /** Clears the failure recorded for the runner `id`, keeping its checkpoint where `registry` has it, if it failed. */
  def recover(registry: Map[RunnerId, Backend.Registration], id: RunnerId): Option[Swap] =
    registry
      .get(id)
      .filter(_.failure.isDefined)
      .map(registration => Swap(id, Some(registration), Some(registration.copy(failure = None))))
