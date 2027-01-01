package io.taig.grimm.store

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Clock
import cats.effect.Resource
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.DateTime
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Metadata
import io.taig.grimm.Position

import java.time.Instant

/** Takes the history an application had before it moved onto Grimm into a store that was never opened, so that nothing
  * reacts to any of it (ADR 0044).
  */
object Import:
  /** An event of the event model `X` as an import takes it: `Import.Of[model.type]`. */
  type Of[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]] =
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
    * does. A store that is opened while the import runs waits for it to end, whether it succeeds or fails. One that is
    * opened afterwards is held to the tags that `model` declares, as if it had been started with it.
    *
    * If an import with an older release of Grimm failed on the store, its tables are still there. They are migrated
    * first, in a commit of their own (ADR 0059).
    *
    * `since` is as far back as the history goes, such as the day the old application went live. An event recorded
    * before it, or after the moment it is imported, is a [[Defect.Untimely]]: old tables hold dates that stand for no
    * date, such as 1970-01-01 or 9999-12-31, and once such a time is imported, it can't be corrected.
    */
  def apply[F[_]](using
      F: Async[F]
  )[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](
      model: X,
      backend: Backend.Factory[F],
      since: Instant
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
          migrate(opened) *> opened.appending: transaction =>
            transaction.registry.flatMap(ensureUnopened(transaction, _)) *>
              history
                .map(NonEmptyList.fromList)
                // An empty batch never reaches the backend
                .unNone
                .evalMap(stamp(model, since, Ids(random), _).flatMap(Store.seal(keys, random)))
                .evalMap(transaction.insert(_, condition = None))
                .compile
                .drain *>
              // So that the first store opened on these events is held to the tags they were given (ADR 0048)
              transaction.record(Tagging.of(model))

  /** Brings the tables that an older release left in the store that `backend` opens to this one's, such as after an
    * import that failed, unless the store was opened: then nothing is migrated, as it isn't imported into either.
    */
  private def migrate[F[_]](backend: Backend[F])(using F: MonadThrow[F]): F[Unit] =
    val migrating = backend.takingOver: transaction =>
      ensureUntenured(transaction) *> transaction.migrate *>
        transaction.registry.flatMap(ensureUnopened(transaction, _))
    backend.outdated.flatMap(migrating.whenA(_))

  /** Raises a [[Defect.Unimportable]] if an application version holds or held the store. */
  private def ensureUntenured[F[_]](transaction: Backend.Transaction[F])(using F: MonadThrow[F]): F[Unit] =
    transaction.tenure.flatMap(tenure => F.raiseWhen(tenure.isDefined)(Defect.Unimportable("it was opened before")))

  /** Raises a [[Defect.Unimportable]] unless the store was never opened and holds no event. A store that was opened has
    * a tenure, unless that was before stores had tenures (ADR 0056): then it has an erasure runner in the `registry`,
    * whatever else its event model declares. A read model version alone is what a start left that never got to open the
    * store. A takeover waits for `transaction` to end, so this holds for every batch.
    */
  private def ensureUnopened[F[_]](
      transaction: Backend.Transaction[F],
      registry: Map[RunnerId, Backend.Registration]
  )(using F: MonadThrow[F]): F[Unit] =
    val erasing = registry.keySet.exists { case _: RunnerId.Erasure => true; case _ => false }
    for
      _ <- ensureUntenured(transaction)
      _ <- F.raiseWhen(erasing)(Defect.Unimportable("it was opened before"))
      head <- transaction.head
      _ <- F.raiseWhen(head > Position.start)(Defect.Unimportable("it holds events"))
    yield ()

  /** `batch` as it is appended, but for its personal values, each event with its own time and metadata and a new id.
    * One of another event type than the event set's one of its name is a [[io.taig.grimm.ForeignEvent]], and one
    * recorded before `since` or after now a [[Defect.Untimely]].
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def stamp[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]](
      model: X,
      since: Instant,
      ids: Ids[F],
      batch: NonEmptyList[Of[X]]
  )(using F: MonadThrow[F], clock: Clock[F]): F[NonEmptyList[NewEvent]] =
    // `model` is the `X` whose metadata is `Meta[X]`
    val schema = model.events.metadata.asInstanceOf[Metadata[EventModel.Meta[X]]]
    for
      // The interpreter checks what a decision returns, which these events don't come from
      _ <- model.events.foreign(batch.toList.map(_.event)).traverse_(F.raiseError[Unit])
      now <- Time.now[F]
      events <- batch.traverse: imported =>
        val recorded = DateTime.truncated(imported.recorded)
        val untimely = recorded.isBefore(DateTime.truncated(since)) || recorded.isAfter(now)
        for
          _ <- F.raiseWhen(untimely)(Defect.Untimely(imported.event.eventType.name, imported.recorded, since, now))
          id <- ids.next
          stamped <- Store.stamp(schema, imported.metadata, imported.event, id, recorded).liftTo[F]
        yield stamped.event
    yield events
