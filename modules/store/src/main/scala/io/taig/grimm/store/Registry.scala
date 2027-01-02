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
        again.filter(_ < registration.checkpoint).map(again => reposition(erasure, registration, again))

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

  /** Moves the checkpoint of the runner `id` from where `registration` has it to `to`, as it is done with everything up
    * to there, which clears its failure.
    */
  def advance(id: RunnerId, registration: Backend.Registration, to: Position): Swap =
    Swap(id, Some(registration), Some(registration.copy(checkpoint = to, failure = None)))

  /** Moves the checkpoint of the runner `id` from where `registration` has it to `to`, which says nothing of whether it
    * gets anything done. So its failure stays (ADR 0075).
    */
  def reposition(id: RunnerId, registration: Backend.Registration, to: Position): Swap =
    Swap(id, Some(registration), Some(registration.copy(checkpoint = to)))

  /** `registration` once the runner's port asked `at` a time to be left alone, `until` another one if it named it. It
    * did so for a call that began while `pauseBefore` was the runner's last pause.
    *
    * While the pause lasts, that call ran beside the one that began it. So it counts as the same refusal, and the
    * latest time that any of them names is the one that holds. A time that is over is as good as none.
    *
    * As long as the port hasn't answered since an earlier pause, this one goes on from there, so the runner pauses
    * since the first of them.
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
        val refusals =
          over.fold(1)(pause => if pauseBefore.exists(_.is(pause)) then pause.refusals + 1 else pause.refusals)
        val until = named.getOrElse(at.plusNanos(pauses.after(refusals).toNanos))
        Backend.Pause(since = over.fold(at)(_.since), until, refusals)
    val began = registration.pause.filter(_.lasts(at)).fold(at)(_.until)
    val longer = java.time.Duration.between(began, pause.until)
    registration.copy(pause = Some(pause), pausedFor = registration.pausedFor.plus(longer))

  /** `registration` once the runner's port answered, `at` a time, a call that began while `pauseBefore` was the
    * runner's last pause. It ends that pause, and no other one: one that began since was asked for after this call was
    * made. But the port did answer, so it has asked to be left alone without an answer only since then.
    */
  def answered(
      registration: Backend.Registration,
      pauseBefore: Option[Backend.Pause],
      at: Instant
  ): Backend.Registration =
    val pause = registration.pause.filterNot(pause => pauseBefore.exists(_.is(pause)))
    registration.copy(pause = pause.map(_.copy(since = at)))

  /** Records `failure` for the runner `id`, keeping its checkpoint where `registry` has it, if it is registered. If
    * `registry` has an earlier failure of it, it got nothing done since that one, so it has failed for as long.
    */
  def fail(registry: Map[RunnerId, Backend.Registration], id: RunnerId, failure: Backend.Failure): Option[Swap] =
    registry
      .get(id)
      .map: registration =>
        val since = (failure.since :: registration.failure.map(_.since).toList).min
        Swap(id, Some(registration), Some(registration.copy(failure = Some(failure.copy(since = since)))))

  /** Records that the runner `id` took a step after it failed, if it did, keeping its checkpoint where `registry` has
    * it. One that goes through the events is done with some or at the head, so that clears its failure. An automation
    * or a job may only have counted a crash, met a pause or failed at something by its own fault, so its failure stays
    * until it is done with something (ADR 0075).
    */
  def resume(registry: Map[RunnerId, Backend.Registration], id: RunnerId): Option[Swap] = id match
    case RunnerId.ReadModel(_) | RunnerId.Erasure(_) => recover(registry, id)
    case RunnerId.Automation(_) | RunnerId.Job(_)    =>
      for
        registration <- registry.get(id)
        failure <- registration.failure.filterNot(_.resumed)
      yield Swap(id, Some(registration), Some(registration.copy(failure = Some(failure.copy(resumed = true)))))

  /** Clears the failure recorded for the runner `id`, keeping its checkpoint where `registry` has it, if it failed. */
  def recover(registry: Map[RunnerId, Backend.Registration], id: RunnerId): Option[Swap] =
    registry
      .get(id)
      .filter(_.failure.isDefined)
      .map(registration => Swap(id, Some(registration), Some(registration.copy(failure = None))))
