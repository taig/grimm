package io.taig.grimm.store

import cats.MonadThrow
import cats.effect.Concurrent
import cats.effect.Ref
import cats.syntax.all.*

/** `backend` as an application version writes to it for as long as the tenure numbered `expected` holds the store, or
  * none does: every transaction first compares that with the tenure that holds the store now, and is refused as
  * `refusal` says once another application version took it over (ADR 0056). As a takeover waits for the transactions
  * that read the tenure, whatever this one commits, it commits before the next version starts from it.
  *
  * The rule is written here alone, for every backend and every write. What only reads is never refused, and neither is
  * what a node holds beside its transactions, which is no write.
  *
  * The first refusal of a store that was opened is reported to `signal`, once it left its transaction, and no other one
  * is.
  */
final private[grimm] class Tenured[F[_]] private (
    backend: Backend[F],
    expected: F[Option[TenureNumber]],
    refusal: TenureNumber => Defect,
    reported: Ref[F, Boolean],
    signal: Signal => F[Unit]
)(using F: Concurrent[F])
    extends Backend[F]:
  export backend.{
    attempts,
    backlog,
    count,
    countPer,
    entries,
    eventTypes,
    format,
    head,
    idle,
    keys,
    lookup,
    node,
    occupied,
    outdated,
    read,
    registry,
    rows,
    runnerLockHolder,
    startable,
    tenure,
    vacated,
    versions,
    workload
  }

  override def transaction[A](body: Backend.Transaction[F] => F[A]): F[A] =
    reporting(backend.transaction(transaction => holding(transaction) *> body(transaction)))

  override def appending[A](body: Backend.Appending[F] => F[A]): F[A] =
    reporting(backend.appending(transaction => holding(transaction) *> body(transaction)))

  override def takingOver[A](body: Backend.TakingOver[F] => F[A]): F[A] =
    reporting(backend.takingOver(transaction => holding(transaction) *> body(transaction)))

  /** Refuses `transaction` unless the store is still held in this tenure. */
  private def holding(transaction: Backend.Transaction[F]): F[Unit] =
    (transaction.tenure, expected).flatMapN:
      case (held, expected) if held.map(_.number) == expected => F.unit
      case (Some(held), _)                                    => F.raiseError(refusal(held.number))
      case (None, _) => F.raiseError(IllegalStateException("The store lost its tenure"))

  /** `writing`, reporting its refusal if it is the first one. Once it started, reporting can't be cancelled: a runner
    * that is refused next stops the others, and one of them may be reporting.
    */
  private def reporting[A](writing: F[A]): F[A] =
    writing.onError:
      case Defect.Replaced(tenure, by) =>
        F.uncancelable(_ => reported.getAndSet(true).flatMap(signal(Signal.Tenure.Replaced(tenure, by)).unlessA(_)))

private[grimm] object Tenured:
  /** `backend` as a store writes to it that was opened in `tenure`: refused as a [[Defect.Replaced]] once that ended,
    * which it reports to `signal`.
    */
  def apply[F[_]](backend: Backend[F], tenure: Backend.Tenure, signal: Signal => F[Unit])(using
      Concurrent[F]
  ): F[Backend[F]] =
    val refusal = Defect.Replaced(tenure.number, _)
    Ref.of[F, Boolean](false).map(new Tenured(backend, Some(tenure.number).pure[F], refusal, _, signal))

  /** `backend` as the application version writes to it that is about to end the tenure `before`, or to begin the first
    * one: refused as a [[Defect.Overtaken]] once yet another version took the store over. Which tenure that is may
    * change, so it is asked for in each transaction.
    */
  def building[F[_]](backend: Backend[F], before: F[Option[Backend.Tenure]])(using Concurrent[F]): F[Backend[F]] =
    Ref
      .of[F, Boolean](false)
      .map(new Tenured(backend, before.map(_.map(_.number)), Defect.Overtaken(_), _, Signal.ignore))

  /** `writing`, or `failed` if it fails, but for a [[Defect.Replaced]], which no attempt ever gets past. */
  def unlessReplaced[F[_], A](writing: F[A], failed: A)(using F: MonadThrow[F]): F[A] =
    writing.handleErrorWith:
      case replaced: Defect.Replaced => F.raiseError(replaced)
      case _                         => F.pure(failed)

  /** Raises a [[Defect.Replaced]] if another application version took over the store that `backend` writes to. What
    * only reads isn't refused then, but may fail on what that version wrote or deleted, so whatever such a failure
    * stops asks this first. It writes nothing, and does nothing if the store can't answer.
    */
  def confirm[F[_]: MonadThrow](backend: Backend[F]): F[Unit] =
    unlessReplaced(backend.transaction(_ => ().pure[F]), failed = ())
