package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Concurrent
import cats.syntax.all.*
import fs2.Chunk
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag

import scala.collection.immutable.SortedSet

/** What a store commits to `backend` that folds the read models it keeps, `readModels`: written once, over the
  * backend's transactions, for every backend (ADR 0032). Every batch it folds is revealed by the store's own reveal
  * pass, `reveal`, as it is read, never caching a key from one batch to the next: inside the transaction that writes
  * its rows, but for a rebuild's batches up to its head, which it reveals as it reads them, before any transaction.
  */
final private[grimm] class Commits[F[_]](
    backend: Backend[F],
    readModels: List[Backend.ReadModel],
    reveal: Encryption.Reveal[F]
)(using F: Concurrent[F]):
  private val inlineReadModels: List[Backend.ReadModel] = readModels.filter(_.inline)

  /** Appends `events` in order, after every event stored, unless `condition` selects an event: then it appends nothing
    * and returns [[Backend.Conflict]]. Without a condition, it always appends. An id that is stored already, or that
    * occurs twice in `events`, is a [[Defect.DuplicateId]] raised in `F`. A store-wide lock that isn't free in time is
    * a [[Defect.LockTimeout]].
    *
    * In the same appending transaction, it folds the appended events into every inline read model that handles one of
    * them, and moves its version's checkpoint to the last of them, unless it is past it already. Only then are they
    * revealed, so an append that folds nothing reads no key. It reads the rows of all these read models at once, and
    * writes them at once, as every other append waits for it. A fold that fails is a [[Defect.Unfoldable]] raised in
    * `F`, and nothing is appended. Every inline read model was [[Backend.Transaction.register]]ed before. It returns
    * the rows as it wrote them, beside the positions of the events.
    */
  def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, Commits.Appended]] =
    backend.appending(append(_)(events, condition))

  /** Appends `events` inside `transaction`, as [[append]] does in one of its own: for a command that read what it
    * decided on in the same transaction, while it holds the store-wide lock.
    */
  def append(transaction: Backend.Appending[F])(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, Commits.Appended]] =
    transaction
      .insert(events, condition)
      .flatMap(_.traverse(stored => deliver(transaction, stored).map(Commits.Appended(stored.map(_.position), _))))

  /** The head once every append in progress has committed or rolled back: it waits for the store-wide lock, as an
    * append does, and reads the head while it holds it. Every append that revealed a personal value before this was
    * called is at or below it.
    */
  val committedHead: F[Position] = backend.appending(_.head)

  /** Folds the rows of `readModel` at `keys` again, from the projection's initial state, and overwrites them, leaving
    * the checkpoint as it is. It folds the events that carry each key's value for every kept-by tag type, of the types
    * `readModel` handles, into those rows only: outside the store-wide lock up to a head, revealing them batch by batch
    * as they are read, then inside an appending transaction the events appended since, before it writes the rows over
    * what is stored. So appends wait for that tail alone. Its version is [[Backend.Transaction.register]]ed.
    *
    * The rows it writes reflect every event up to the head, so a catch-up that lags behind it skips their events by the
    * fold-once rule and folds none of them twice.
    */
  def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]): F[Unit] =
    val rebuilt = keys.toList.toSet
    Commits
      .handledAt(readModel, keys)
      .traverse_ : query =>
        // Folds a batch of revealed events onto the rows folded so far
        def foldOnto(rows: Map[List[String], Backend.Folded], events: Chunk[StoredEvent]) =
          readModel
            .fold(rows.values.map(_.row).toList, events.toList, rebuilt)
            .map(changed => rows ++ changed.map(folded => folded.row.key -> folded))
            .liftTo[F]
        for
          head <- backend.head
          built <- backend
            .read(query, Position.start, head)
            .chunks
            .evalMap(reveal)
            .evalScan(Map.empty[List[String], Backend.Folded])(foldOnto)
            .compile
            .lastOrError
          _ <- backend.appending: transaction =>
            for
              upTo <- transaction.head
              tail <- transaction.events(query, head, upTo, limit = None)
              rows <- if tail.isEmpty then F.pure(built) else reveal(Chunk.from(tail)).flatMap(foldOnto(built, _))
              _ <- transaction.write(readModel, rows.values.toList, overwrite = true).whenA(rows.nonEmpty)
            yield ()
        yield ()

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
    backend.transaction(catchUp(_)(readModel, from, upTo, maxBatch))

  /** Folds one batch of `readModel` inside `transaction`, as [[catchUp]] does in one of its own. */
  private def catchUp(
      transaction: Backend.Transaction[F]
  )(readModel: Backend.ReadModel, from: Position, upTo: Position, maxBatch: Int): F[Option[Position]] =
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
        .flatMap(revealed => fold(transaction, NonEmptyList.one(readModel), revealed.toList))
        .flatMap(_.traverse_(transaction.write(_, _, overwrite = false)))
        .whenA(moved && events.nonEmpty)
    yield Option.when(moved)(reached)

  /** Catches `readModel` up from its checkpoint `from` to `upTo` inside `transaction`, which nothing else that catches
    * it up runs beside, in batches of at most `batch` events.
    */
  def catchUpTo(
      transaction: Backend.TakingOver[F]
  )(readModel: Backend.ReadModel, from: Position, upTo: Position, batch: Int): F[Unit] =
    if from >= upTo then F.unit
    else
      catchUp(transaction)(readModel, from, upTo, batch)
        .flatMap(_.liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} moved during a takeover")))
        .flatMap(catchUpTo(transaction)(readModel, _, upTo, batch))

  /** Catches `readModel` up to `upTo` in [[catchUp]]s of at most `batch` events, from its checkpoint, handing
    * `progress` where each one moved the checkpoint to. A catch-up that finds the checkpoint moved by another goes on
    * from where that one left it.
    */
  def catchUpTo(readModel: Backend.ReadModel, upTo: Position, batch: Int, progress: Position => F[Unit]): F[Unit] =
    def from(checkpoint: Position): F[Unit] =
      if checkpoint >= upTo then F.unit
      else
        catchUp(readModel, checkpoint, upTo, batch).flatMap:
          case Some(reached) => progress(reached) *> from(reached)
          case None          => catchUpTo(readModel, upTo, batch, progress)

    checkpoint(readModel).flatMap(from)

  /** One [[catchUp]] of `readModel` of at most `batch` events, from its checkpoint towards the head: true if it is
    * there, so there is nothing to do for now. A step that finds the checkpoint moved by another catch-up isn't idle:
    * the next one goes on from there.
    */
  def stepTowardsHead(readModel: Backend.ReadModel, batch: Int): F[Boolean] =
    for
      head <- backend.head
      checkpoint <- checkpoint(readModel)
      reached <- if checkpoint >= head then F.pure(Some(head)) else catchUp(readModel, checkpoint, head, batch)
    yield reached.contains(head)

  /** The checkpoint of `readModel`'s version, which acquiring the store registered. */
  def checkpoint(readModel: Backend.ReadModel): F[Position] =
    Runners
      .checkpoint(backend, readModel.id)
      .flatMap(_.liftTo[F](IllegalStateException(s"The read model ${readModel.id.show} isn't registered")))

  /** Folds `appended` into every inline read model that handles one of them, inside `transaction`, and returns the rows
    * it wrote of each of these, by its id.
    */
  private def deliver(
      transaction: Backend.Transaction[F],
      appended: NonEmptyList[StoredEvent]
  ): F[Map[ReadModel.Id, List[Backend.Row]]] =
    // Only what an inline read model folds is revealed, so an append that folds nothing reads no key
    NonEmptyList
      .fromList(inlineReadModels.filter(readModel => appended.exists(readModel.handled)))
      .traverse: folding =>
        for
          revealed <- reveal(Chunk.from(appended.toList))
          folded <- fold(transaction, folding, revealed.toList)
          _ <- transaction.advance(folded, appended.last.position)
        yield folded.toList.map((readModel, rows) => readModel.id -> rows.map(_.row)).toMap
      .map(_.getOrElse(Map.empty))

  /** Folds `events` into the rows of each of `readModels` they route to, as `transaction` holds them, and returns each
    * with its rows that changed.
    */
  private def fold(
      transaction: Backend.Transaction[F],
      readModels: NonEmptyList[Backend.ReadModel],
      events: List[StoredEvent]
  ): F[NonEmptyList[(Backend.ReadModel, List[Backend.Folded])]] =
    transaction
      .rows(readModels.map(readModel => readModel -> events.flatMap(readModel.routes).distinct))
      .flatMap: rows =>
        readModels
          .traverse(readModel => readModel.fold(rows.getOrElse(readModel.id, Nil), events).tupleLeft(readModel))
          .liftTo[F]

private[grimm] object Commits:
  /** What an append committed: the `positions` of its events, in order, and the `rows` it folded them into, as it wrote
    * them, by the id of the inline read model they are of. One whose events led to no row has none.
    */
  final case class Appended(positions: NonEmptyList[Position], rows: Map[ReadModel.Id, List[Backend.Row]])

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
    handledTypes(readModel).map(types => Query.Items(NonEmptyList.one(QueryItem(types, Set.empty))))

  /** The query for every event `readModel` handles that carries, for one of `keys`, its value of every kept-by tag
    * type, unless it handles none.
    */
  private def handledAt(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]): Option[Query] =
    handledTypes(readModel).map: types =>
      Query.Items(
        keys.map(key => QueryItem(types, readModel.keys.zip(key).map((tagType, value) => Tag(tagType, value)).toSet))
      )

  /** The event types `readModel` handles, unless it handles none. */
  private def handledTypes(readModel: Backend.ReadModel): Option[NonEmptySet[String]] =
    NonEmptySet.fromSet(SortedSet.from(readModel.handles))
