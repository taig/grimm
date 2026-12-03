package io.taig.grimm.store

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.syntax.all.*
import fs2.Chunk
import io.taig.grimm.Position

/** What a store commits to `backend` that folds the read models it keeps, `readModels`: written once, over the
  * backend's transactions, for every backend (ADR 0032). Every batch it folds is revealed by the store's own reveal
  * pass, `reveal`, inside the transaction, never caching a key from one batch to the next.
  */
final private[grimm] class Commits[F[_]](
    backend: Backend[F],
    readModels: List[Backend.ReadModel],
    reveal: Backend.Reveal[F]
)(using F: MonadThrow[F]):
  private val inlineReadModels: List[Backend.ReadModel] = readModels.filter(_.inline)

  /** Appends `events` in order, after every event stored, unless `condition` selects an event: then it appends nothing
    * and returns [[Backend.Conflict]]. Without a condition, it always appends. An id that is stored already, or that
    * occurs twice in `events`, is a [[Defect.DuplicateId]] raised in `F`. A store-wide lock that isn't free in time is
    * a [[Defect.LockTimeout]].
    *
    * In the same appending transaction, it folds the appended events into every inline read model that handles one of
    * them, and moves its version's checkpoint to the last of them, unless it is past it already. Only then are they
    * revealed, so an append that folds nothing reads no key. A fold that fails is a [[Defect.Unfoldable]] raised in
    * `F`, and nothing is appended. Every inline read model was [[Backend.register]]ed before.
    */
  def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]] =
    backend.appending: transaction =>
      transaction
        .insert(events, condition)
        .flatTap(_.traverse_(deliver(transaction, _)))
        .map(_.map(_.map(_.position)))

  /** Folds `appended` into every inline read model that handles one of them, inside `transaction`. */
  private def deliver(transaction: Backend.Transaction[F], appended: NonEmptyList[StoredEvent]): F[Unit] =
    val folding = inlineReadModels.filter(readModel => appended.exists(readModel.handled))
    // Only what an inline read model folds is revealed, so an append that folds nothing reads no key
    NonEmptyList
      .fromList(folding)
      .traverse_ : folding =>
        reveal(Chunk.from(appended.toList)).flatMap: revealed =>
          folding.traverse_ : readModel =>
            fold(transaction, readModel, revealed.toList) *>
              transaction.advance(readModel, appended.last.position)

  /** Folds `events` into the rows of `readModel` they route to, as `transaction` holds them, and writes the rows that
    * changed, keeping the fold-once rule.
    */
  private def fold(
      transaction: Backend.Transaction[F],
      readModel: Backend.ReadModel,
      events: List[StoredEvent]
  ): F[Unit] =
    transaction
      .rows(readModel, events.flatMap(readModel.routes).distinct)
      .flatMap(readModel.fold(_, events).liftTo[F])
      .flatMap(transaction.write(readModel, _, overwrite = false))
