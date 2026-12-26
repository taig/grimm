package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Tag

/** How the application version that `model` declares comes to hold the store behind `backend`, whose read models are
  * `declared` (ADR 0057). If it holds the store already, it joins the nodes that do, and nothing else happens. If
  * another version holds it, or none does, it first builds every read model version that isn't current, beside whatever
  * runs, and then takes the store over in one transaction. Until that commits, the version before it reads and writes
  * as ever, and if anything fails, it goes on.
  *
  * Every event it folds is revealed through `reveal`. What it builds and takes over is reported to `signal`.
  */
final private[store] class Takeover[F[_]](
    backend: Backend[F],
    model: EventModel[?, ?, ?, ?, ?, ?, ?],
    declared: List[Backend.ReadModel],
    reveal: Encryption.Reveal[F],
    settings: Store.Settings,
    signal: Signal => F[Unit]
)(using F: Async[F]):
  import Takeover.*

  /** The application version that is to hold the store. */
  private val version: Fingerprint = Fingerprint.application(model, backend.format)

  private val erasure: RunnerId.Erasure = ErasureRunner.id(model.erasing)

  /** The tenure that holds the store, if one does. */
  private val held: F[Option[Backend.Tenure]] = backend.transaction(_.tenure)

  /** `held`, if it is a tenure of this application version. */
  private def own(held: Option[Backend.Tenure]): Option[Backend.Tenure] = held.filter(_.version == version)

  /** The tenure in which this application version holds the store, once it does: the one that another node of it began,
    * or a new one, which ends that of the version before. One node at a time builds, and the others wait for it, to
    * join the tenure it began.
    */
  val tenure: F[Backend.Tenure] =
    held.map(own).flatMap(_.fold(backend.building.surround(held.flatMap(succeed)))(F.pure))

  /** The tenure in which this application version holds the store, once it does, given the one that held it `before`,
    * while no other node builds. If anything fails, what was built is dropped, as nothing goes on with it, and it may
    * hold the values of someone who is erased next.
    */
  private def succeed(before: Option[Backend.Tenure]): F[Backend.Tenure] =
    own(before) match
      case Some(joined) => F.pure(joined)
      case None         =>
        for
          // An import holds a store that no version holds yet, and what it brings has to be judged and built
          _ <- backend.takingOver(_ => F.unit).whenA(before.isEmpty)
          writing <- Tenured.building(backend, before)
          commits = Commits(writing, declared, reveal)
          tenure <- build(writing, commits)
            .flatMap(takeOver(writing, commits, _))
            .guaranteeCase(outcome => giveUp(writing).voidError.unlessA(outcome.isSuccess))
            // Another node of this version was faster, which only happens if this one lost the right to build alone
            .recoverWith { case overtaken: Defect.Overtaken => held.map(own).flatMap(_.liftTo[F](overtaken)) }
        yield tenure

  /** Drops every version that `backend` stores and that never became current. */
  private def giveUp(backend: Backend[F]): F[Unit] =
    backend.versions.flatMap(versions => backend.transaction(discard(_, versions)))

  /** Drops those of the stored `versions` in `transaction` that aren't current: what a start left half built. */
  private def discard(transaction: Backend.Transaction[F], versions: List[Backend.Version]): F[Unit] =
    versions.filterNot(_.current).traverse_(version => transaction.discard(version.id))

  /** Builds every declared version that isn't current through `backend`, whose writes are refused once another version
    * took the store over, and `commits`, which writes to it. What an earlier start left half built is dropped first,
    * whatever its declaration was, because it may hold values that were erased since. A version that is current, but
    * that nobody kept up, is caught up. All of them are at the head then, but for what was appended while the last one
    * was caught up. Nothing that the application version before goes on with is touched.
    *
    * Refuses a start before it builds anything: as a [[Defect.Retagged]], a [[Defect.Unversioned]] or a
    * [[Defect.InUse]].
    */
  private def build(backend: Backend[F], commits: Commits[F]): F[Built] =
    /** Judges the events that follow `judged`, and answers up to where it did. */
    def judge(judged: Position): F[Position] =
      for
        head <- backend.head
        eventTypes <- backend.eventTypes
        _ <- refuseRetagged(eventTypes)(backend.read(_, after = judged, upTo = head))
      yield head
    for
      judged <- judge(Position.start)
      // Before the first event is folded, as an erasure that is handled from here on may miss what is built of it
      registry <- backend.registry
      versions <- backend.versions
      _ <- unversioned(versions).traverse_(F.raiseError[Unit])
      due = Due.among(declared, versions)
      _ <- backend.transaction: transaction =>
        discard(transaction, versions) *> due.lacking.traverse_(transaction.register)
      _ <- due.stale.traverse_(catchUp(backend, commits, _))
      _ <- due.lacking.traverse_ : readModel =>
        catchUp(
          backend,
          commits,
          readModel,
          (reached, head) => signal(Signal.Startup.BuildProgress(readModel.id, reached, head))
        ) *>
          // Only now that it has its rows, as an index is filled faster than it is kept up
          backend.transaction(_.index(readModel))
      _ <- approach(backend, commits, due.lacking ++ due.stale)
      // Once more, as a build may take long, and what is left to judge holds up every append
      judged <- judge(judged)
    yield Built(judged, registry.get(erasure).fold(Position.start)(_.checkpoint))

  /** Catches `readModel` up to the head, handing `progress` where each batch moved its checkpoint to, and that head. */
  private def catchUp(
      backend: Backend[F],
      commits: Commits[F],
      readModel: Backend.ReadModel,
      progress: (Position, Position) => F[Unit] = (_, _) => F.unit
  ): F[Unit] =
    backend.head.flatMap(head => commits.catchUpTo(readModel, head, settings.batch, progress(_, head)))

  /** Catches `readModels` up again until none is more than a batch behind the head, so that little is left to fold
    * while every append waits for the takeover. It stops as well once they don't get any closer, as while events are
    * appended faster than they are folded.
    */
  private def approach(backend: Backend[F], commits: Commits[F], readModels: List[Backend.ReadModel]): F[Unit] =
    def closer(than: Long): F[Unit] =
      for
        head <- backend.head
        checkpoints <- readModels.traverse(commits.checkpoint)
        behind = checkpoints.map(head.value - _.value).maxOption.getOrElse(0L)
        _ <- (readModels.traverse_(catchUp(backend, commits, _)) *> closer(than = behind))
          .whenA(behind > settings.batch && behind < than)
      yield ()
    closer(than = Long.MaxValue)

  /** Takes the store over in one transaction of `backend`, which no other one runs beside, now that everything is
    * `built`: folds what was appended since, makes every declared version current, registers the erasure runner and the
    * automations, records the taggings, frees the runner lock and begins the tenure. If any of it fails, none of it
    * happened. It goes by what is stored when it begins, and never by what this node remembers to have built.
    */
  private def takeOver(backend: Backend[F], commits: Commits[F], built: Built): F[Backend.Tenure] =
    backend
      .takingOver: transaction =>
        for
          head <- transaction.head
          eventTypes <- transaction.eventTypes
          // The events up to `judged` were judged already, by taggings that only change with the tenure
          _ <- refuseRetagged(eventTypes): query =>
            Stream.evals(transaction.events(query, after = built.judged, upTo = head, limit = None))
          versions <- transaction.versions
          registry <- transaction.registry
          due = Due.among(declared, versions)
          // The next append folds into every inline read model, so all of them have to be at the head, even one that was
          // asynchronous before. An asynchronous one that was kept up goes on from its checkpoint
          _ <- (due.lacking ++ due.stale ++ declared.filter(_.inline))
            .distinctBy(_.id)
            .traverse_ : readModel =>
              checkpoint(versions, registry, readModel)
                .liftTo[F]
                .flatMap(commits.catchUpTo(transaction)(readModel, _, head, settings.batch))
          _ <- due.lacking.traverse_(transaction.replace)
          _ <- transaction.maintain(declared)
          automations = model.automations.map(_.name)
          swaps = Registry.erasure(registry, erasure, erasingAgain(due, built)).toList ++
            Registry.undeclared(registry, erasure, automations) ++
            Registry.missing(registry, automations, head)
          _ <- swaps.traverse_(_.in(transaction))
          _ <- transaction.record(Tagging.of(model))
          _ <- transaction.freeRunnerLock
          tenure <- transaction.begin(version)
          undeclared = versions.map(_.id).filterNot(id => declared.exists(_.id.name == id.name))
        yield (
          tenure,
          undeclared.map(Signal.Startup.Undeclared(_)) ++ due.lacking.map(_.id).map(Signal.Startup.Built(_))
        )
      .flatMap((tenure, reported) => reported.traverse_(signal).as(tenure))

  /** From where on the erasure runner has to erase again what it erased already, if it has to, now that the read models
    * that were `due` are taken over: whatever it erased since the build began, which those that were built may have
    * missed, and whatever it ever erased, if one is stale, as no erasure reached it while nobody kept it up.
    */
  private def erasingAgain(due: Due, built: Built): Option[Position] =
    if due.stale.nonEmpty then Some(Position.start) else Option.when(due.lacking.nonEmpty)(built.erased)

  /** The checkpoint of `readModel`'s version in the `registry`, if it is among the stored `versions` as it is declared.
    * It isn't if another node dropped it, which only happens if this one lost the right to build alone.
    */
  private def checkpoint(
      versions: List[Backend.Version],
      registry: Map[RunnerId, Backend.Registration],
      readModel: Backend.ReadModel
  ): Either[Throwable, Position] =
    registry
      .get(RunnerId.ReadModel(readModel.id))
      .filter(_ => versions.exists(stored => stored.id == readModel.id && stored.fingerprint == readModel.fingerprint))
      .map(_.checkpoint)
      .toRight(IllegalStateException(s"The read model ${readModel.id.show} was dropped while it was built"))

  /** The refusal of the declared read models whose current version, among the stored `versions`, has another
    * fingerprint, if any. One that isn't current is dropped and built anew, whatever it has.
    */
  private def unversioned(versions: List[Backend.Version]): Option[Defect.Unversioned] =
    val fingerprints = versions.filter(_.current).map(version => version.id -> version.fingerprint).toMap
    NonEmptyList
      .fromList(declared.filter(readModel => fingerprints.get(readModel.id).exists(_ != readModel.fingerprint)))
      .map(changed => Defect.Unversioned(changed.map(_.id)))

  /** Refuses the event types of the model whose tags changed since `stored` was recorded, if the store holds events of
    * them, as a [[Defect.Retagged]]. One that has no tagging recorded is new, or its store was last started before it
    * recorded any, so it is taken as it is declared.
    *
    * A tag that is derived from another field is only refused if it gives an event that `read` finds another tag. A new
    * version may keep the same value in another field, which its upcaster knows and a path doesn't tell.
    */
  private def refuseRetagged(stored: List[Backend.EventType])(read: Query => Stream[F, StoredEvent]): F[Unit] =
    val recorded = stored.filter(_.holds).map(eventType => eventType.name -> eventType.tagging).toMap
    model.events.types
      .traverseFilter: eventType =>
        recorded
          .get(eventType.name)
          .toList
          .flatMap(_.changes(Tagging(eventType)))
          .filterA:
            case Defect.Retagged.Change.Moved(tagType, _, _) => moves(eventType, tagType)(read)
            case _                                           => F.pure(true)
          .map(NonEmptyList.fromList(_).map(Defect.Retagged.Changed(eventType.name, _)))
      .flatMap(NonEmptyList.fromList(_).traverse_(changed => F.raiseError(Defect.Retagged(changed))))

  /** Whether `read` finds an event of `eventType` that carries other tags of the tag type `tagType` than its data gives
    * it now. Reads them up to the first one that does, and all of them if none does.
    */
  private def moves[A](eventType: EventType[?, A, ?], tagType: String)(
      read: Query => Stream[F, StoredEvent]
  ): F[Boolean] =
    val query = Query.Items(NonEmptyList.one(QueryItem(NonEmptySet.one(eventType.name: String), tags = Set.empty)))
    def tags(tags: List[Tag]): Set[Tag] = tags.filter(_.tagType == tagType).toSet
    read(query).chunks
      .evalMap(reveal)
      .unchunks
      .evalMap: event =>
        Store
          .upcast(
            eventType,
            model.events.metadata,
            event.version,
            event.data,
            event.metadata,
            event.id,
            event.recorded
          )
          .bimap(Defect.Undecodable(event.position, _), (data, _) => tags(eventType.tagsOf(data)) != tags(event.tags))
          .liftTo[F]
      .exists(identity)
      .compile
      .lastOrError

private[store] object Takeover:
  /** What a takeover has to know of the build before it: the position up to which every event was `judged` by its tags,
    * and the one up to which the erasure runner had `erased` before anything was revealed.
    */
  final private case class Built(judged: Position, erased: Position)

  /** The declared read models that have to be brought up to the head before the store is taken over: those `lacking` a
    * current version, and those whose current version is `stale`, because the application version that holds the store
    * doesn't declare it, so nobody keeps it up.
    */
  final private case class Due(lacking: List[Backend.ReadModel], stale: List[Backend.ReadModel])

  private object Due:
    /** Those of the `declared` read models that are due, given the `versions` stored. */
    def among(declared: List[Backend.ReadModel], versions: List[Backend.Version]): Due =
      val maintained = versions.filter(_.current).map(version => version.id -> version.maintained).toMap
      val (current, lacking) = declared.partition(readModel => maintained.contains(readModel.id))
      Due(lacking, current.filterNot(readModel => maintained(readModel.id)))
