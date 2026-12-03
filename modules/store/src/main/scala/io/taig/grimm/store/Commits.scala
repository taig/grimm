package io.taig.grimm.store

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.syntax.all.*
import fs2.Chunk
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem

import scala.collection.immutable.SortedSet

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

  /** Folds the events `readModel` handles after its version's checkpoint `from`, up to `upTo`, but at most `maxBatch`
    * of them, into its rows, and moves the checkpoint in the same transaction: to the last event it folded if it folded
    * `maxBatch`, else to `upTo`, even if nothing matched. Returns the new checkpoint, or nothing if the checkpoint
    * wasn't `from` or the version isn't registered: then this one writes nothing. An `upTo` past the head, or a
    * `maxBatch` below one, is refused as [[Commits.refusal]] says, moving nothing.
    *
    * In ADR 0024's order: it reads the batch, moves the checkpoint, which makes catch-ups of one version take turns,
    * and only if that moved it reveals the batch and folds it, keeping the fold-once rule, so a catch-up racing an
    * append or a rebuild folds no event twice. Moving the checkpoint clears the failure its registration records.
    */
  def catchUp(readModel: Backend.ReadModel, from: Position, upTo: Position, maxBatch: Int): F[Option[Position]] =
    backend.transaction: transaction =>
      for
        head <- transaction.head
        _ <- Commits.refusal(upTo, maxBatch, head).traverse_(F.raiseError[Unit])
        events <- Commits
          .handled(readModel)
          .fold(F.pure(List.empty[StoredEvent]))(transaction.events(_, from, upTo, Some(maxBatch)))
        reached = Commits.reached(events, maxBatch, upTo)
        moved <- transaction.move(readModel, from, reached)
        // Only a batch whose checkpoint moved, and that holds an event, is revealed, with the keys as they are now
        _ <- reveal(Chunk.from(events))
          .flatMap(revealed => fold(transaction, readModel, revealed.toList))
          .whenA(moved && events.nonEmpty)
      yield Option.when(moved)(reached)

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

private[grimm] object Commits:
  /** Why a catch-up up to `upTo` with batches of `maxBatch` can't run, with the store's head at `head`, if it can't: a
    * batch of fewer than one event, which would move the checkpoint past events it never folded, or an `upTo` past the
    * head, which would move it past events appended later.
    */
  def refusal(upTo: Position, maxBatch: Int, head: Position): Option[Throwable] =
    if maxBatch < 1 then
      Some(IllegalArgumentException(s"A catch-up folds a batch of at least one event, not $maxBatch"))
    else Option.when(upTo > head)(Defect.BeyondHead(upTo, head))

  /** Where a catch-up up to `upTo` that folded `events`, a batch of at most `maxBatch`, moves its checkpoint: to the
    * last of them if the batch is full, since more events may follow, else to `upTo`.
    */
  def reached(events: Seq[StoredEvent], maxBatch: Int, upTo: Position): Position =
    events.lastOption.filter(_ => events.sizeIs == maxBatch).fold(upTo)(_.position)

  /** The query for every event `readModel` handles, unless it handles none. */
  private def handled(readModel: Backend.ReadModel): Option[Query] =
    NonEmptySet
      .fromSet(SortedSet.from(readModel.handles))
      .map(types => Query.Items(NonEmptyList.one(QueryItem(types, Set.empty))))
