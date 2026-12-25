package io.taig.grimm.store

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Resource
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Metadata
import io.taig.grimm.Position

/** Takes the history an application had before it moved onto Grimm into a store that was never opened, so that nothing
  * reacts to any of it (ADR 0044).
  */
object Import:
  /** An event of the event model `X` as an import takes it: `Import.Of[model.type]`. */
  type Of[X <: EventModel[?, ?, ?, ?, ?, ?, ?]] =
    Imported[Emitted[EventModel.EventTypeNames[X] & String], EventModel.Meta[X]]

  /** Appends every batch of `history`, in order, to the store of `model` that `backend` opens, such as a
    * `PostgresBackend.factory` or a `MemoryDatabase`'s. The events are ordered by their place in the history alone,
    * whatever times they bring. Each is encoded, tagged and given an id like any other, and its personal values are
    * encrypted, but no command decides it and no constraint is checked.
    *
    * All of it is one commit, however many batches there are: if the history fails, or an event of it is refused, no
    * event is appended, and the import can be run again, unless a store was opened in the meantime. Only one batch is
    * held at a time, so a history of any length fits, and a batch is what one statement inserts.
    *
    * Refuses a store that holds events or was opened before, as a [[Defect.Unimportable]], and an event model that
    * [[EventModel#validate]] finds violations in, as a [[Defect.InvalidModel]]. It refuses an event as an open store
    * does, and one whose time no store holds, before the year 1 or after the year 9999, as a [[Defect.Unstorable]]. A
    * store that is opened while the import runs waits for it to end, whether it succeeds or fails.
    */
  def apply[F[_]](using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      backend: Backend.Factory[F]
  )(history: Stream[F, List[Of[X]]]): F[Unit] =
    val acquired = for
      keys <- backend.keys
      random <- Resource.eval(SecureRandom.javaSecuritySecureRandom[F])
      opened <- backend.backend
    yield (keys, random, opened)
    NonEmptyList.fromList(model.validate) match
      case Some(violations) => F.raiseError(Defect.InvalidModel(violations))
      case None             =>
        acquired.use: (keys, random, opened) =>
          opened.appending: transaction =>
            ensureUnopened(transaction) *>
              history
                .map(NonEmptyList.fromList)
                // An empty batch never reaches the backend
                .unNone
                .evalMap(stamp(model, Ids(random), _).flatMap(Store.seal(keys, random)))
                .evalMap(transaction.insert(_, condition = None))
                .compile
                .drain

  /** Raises a [[Defect.Unimportable]] unless the store was never opened and holds no event. Opening a store registers
    * its erasure runner, whatever else its event model declares, so only one that was never opened has an empty
    * registry. The registry stays empty until `transaction` ends, so this holds for every batch.
    */
  private def ensureUnopened[F[_]](transaction: Backend.Appending[F])(using F: MonadThrow[F]): F[Unit] =
    for
      registry <- transaction.registry
      _ <- F.raiseWhen(registry.nonEmpty)(Defect.Unimportable("it was opened before"))
      head <- transaction.head
      _ <- F.raiseWhen(head > Position.start)(Defect.Unimportable("it holds events"))
    yield ()

  /** `batch` as it is appended, but for its personal values, each event with its own time and metadata and a new id.
    * One of another event type than the event set's one of its name is a [[io.taig.grimm.ForeignEvent]].
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def stamp[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?]](model: X, ids: Ids[F], batch: NonEmptyList[Of[X]])(using
      F: MonadThrow[F]
  ): F[NonEmptyList[NewEvent]] =
    // `model` is the `X` whose metadata is `Meta[X]`
    val schema = model.events.metadata.asInstanceOf[Metadata[EventModel.Meta[X]]]
    // The interpreter checks what a decision returns, which these events don't come from
    model.events.foreign(batch.toList.map(_.event)).traverse_(F.raiseError[Unit]) *>
      batch.traverse: imported =>
        ids.next.flatMap: id =>
          Store
            .stamp(schema, imported.metadata, imported.event, id, DateTime.truncated(imported.recorded))
            .map(_.event)
            .liftTo[F]
