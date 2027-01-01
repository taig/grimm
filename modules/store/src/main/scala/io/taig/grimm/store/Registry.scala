package io.taig.grimm.store

import cats.MonadThrow
import cats.syntax.all.*
import io.taig.grimm.Position

/** Which swaps a store makes on its registry (ADR 0031): where a runner starts, which registrations are undeclared, and
  * how a runner advances, fails and recovers. It decides from a registry read, and makes no swap itself, so no backend
  * decides any of it.
  */
private[store] object Registry:
  /** A swap on the registration of the runner `id` from the checkpoint `from` to `next`, as
    * [[Backend.Transaction.swap]] makes it.
    */
  final case class Swap(id: RunnerId, from: Option[Position], next: Option[Backend.Registration]):
    /** Makes this swap on `backend`, in a transaction of its own: true if it wrote. */
    def on[F[_]](backend: Backend[F]): F[Boolean] = backend.transaction(within)

    /** Makes this swap in `transaction`, beside whatever else that does: true if it wrote. */
    def within[F[_]](transaction: Backend.Transaction[F]): F[Boolean] = transaction.swap(id, from, next)

    /** Makes this swap in `transaction`, which nothing else that swaps runs beside, so it finds what it expects. */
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
    def at(position: Position) = Some(Backend.Registration(position, failure = None))
    registry.get(erasure).map(_.checkpoint) match
      case None             => Some(Swap(erasure, from = None, at(Position.start)))
      case Some(checkpoint) => again.filter(_ < checkpoint).map(again => Swap(erasure, Some(checkpoint), at(again)))

  /** The deletes of every registration in `registry` that isn't declared: an erasure runner other than `erasure`, which
    * erases something else, and an automation that isn't among `automations`, so one declared again later starts at the
    * head.
    */
  def undeclared(
      registry: Map[RunnerId, Backend.Registration],
      erasure: RunnerId.Erasure,
      automations: List[String]
  ): List[Swap] =
    registry.toList.collect:
      case (id: RunnerId.Erasure, registration) if id != erasure =>
        Swap(id, Some(registration.checkpoint), next = None)
      case (id @ RunnerId.Automation(name), registration) if !automations.contains(name) =>
        Swap(id, Some(registration.checkpoint), next = None)

  /** The inserts at `head` of every automation among `declared` that `registry` lacks, so it reacts to what happens
    * from now on. One that is registered keeps its checkpoint, whatever changed in its declaration.
    */
  def missing(registry: Map[RunnerId, Backend.Registration], declared: List[String], head: Position): List[Swap] =
    declared
      .map(RunnerId.Automation(_))
      .filterNot(registry.contains)
      .map(Swap(_, from = None, Some(Backend.Registration(head, failure = None))))

  /** Moves the checkpoint of the runner `id` from `from` to `to`, which clears its failure. */
  def advance(id: RunnerId, from: Position, to: Position): Swap =
    Swap(id, Some(from), Some(Backend.Registration(to, failure = None)))

  /** Records `failure` for the runner `id`, keeping its checkpoint where `registry` has it, if it is registered. */
  def fail(registry: Map[RunnerId, Backend.Registration], id: RunnerId, failure: Backend.Failure): Option[Swap] =
    registry
      .get(id)
      .map(registration => Swap(id, Some(registration.checkpoint), Some(registration.copy(failure = Some(failure)))))

  /** Clears the failure recorded for the runner `id`, keeping its checkpoint where `registry` has it, if it failed. */
  def recover(registry: Map[RunnerId, Backend.Registration], id: RunnerId): Option[Swap] =
    registry
      .get(id)
      .filter(_.failure.isDefined)
      .map(registration => Swap(id, Some(registration.checkpoint), Some(registration.copy(failure = None))))
