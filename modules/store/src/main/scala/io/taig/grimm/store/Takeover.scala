package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Mutex
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Tag

import scala.concurrent.duration.Duration

/** How the application version that `model` declares comes to hold the store behind `backend`, whose read models are
  * `declared`, in two steps (ADR 0058). If it holds the store already, it joins the nodes that do, and nothing else
  * happens. If another version holds it, or none does, it is first prepared, which builds every read model version that
  * isn't current, beside whatever runs. Once it is opened, it takes the store over in one transaction (ADR 0057). Until
  * that commits, the version before it reads and writes as ever, and if anything fails, it goes on.
  *
  * One node at a time builds, the one that has the right to, and keeps it until it took the store over. The others have
  * nothing to build, and wait for it once they are opened.
  *
  * Every event it folds is revealed through `reveal`. What it builds and takes over is reported to `signal`.
  *
  * @param node
  *   this node, as the other nodes of the store see it
  * @param since
  *   the tenure that held the store when this version was prepared, if one did. It takes the store over from no other
  *   one: whatever took it over since was started later, or won against this one
  * @param writing
  *   `backend`, which refuses to write as soon as `since` doesn't hold the store anymore
  * @param stage
  *   how far this node got
  * @param opening
  *   held while it opens, so that it opens once at a time
  */
final private[store] class Takeover[F[_]] private (
    backend: Backend[F],
    node: Backend.Node[F],
    model: EventModel[?, ?, ?, ?, ?, ?, ?],
    declared: List[Backend.ReadModel],
    reveal: Encryption.Reveal[F],
    settings: Store.Settings,
    signal: Signal => F[Unit],
    version: Fingerprint,
    since: Option[Backend.Tenure],
    writing: Backend[F],
    stage: Ref[F, Takeover.Stage],
    opening: Mutex[F]
)(using F: Async[F]):
  import Takeover.*

  private val erasure: RunnerId.Erasure = ErasureRunner.id(model.erasing)

  private val commits: Commits[F] = Commits(writing, declared, reveal)

  /** The tenure in which this application version holds the store, or none while `since` still does. Refused as a
    * [[Defect.Overtaken]] if yet another version took the store over.
    */
  private val joined: F[Option[Backend.Tenure]] = tenure(backend).flatMap:
    case Some(held) if held.version == version => F.pure(Some(held))
    case held if held == since                 => F.pure(None)
    case held                                  => F.raiseError(Defect.Overtaken(held.fold(0L)(_.number)))

  /** What a node goes on with that was overtaken by another node of its own version: that one's tenure. It only happens
    * if one of them lost the right to build alone.
    */
  private val rejoined: PartialFunction[Throwable, F[Backend.Tenure]] =
    case overtaken: Defect.Overtaken => joined.flatMap(_.liftTo[F](overtaken))

  /** The tenure in which this application version holds the store, once it does: the one that another node of it began,
    * or a new one, which ends that of the version before.
    *
    * If it fails, what was built stays, so that it can be tried again. Once it succeeded, it answers with the same
    * tenure again.
    */
  val open: F[Backend.Tenure] = opening.lock.surround:
    stage.get.flatMap:
      case Stage.Opened(tenure) => F.pure(tenure)
      case _                    =>
        joined
          .flatMap(_.fold(succeed)(F.pure))
          .flatTap: tenure =>
            // A node that lost what it holds here is right to serve all the same: it is only not waited for
            stage.set(Stage.Opened(tenure)) *> node.occupy(tenure.number).voidError *> node.endBuild.voidError

  /** The tenure in which this application version holds the store, which `since` held when it was asked for: a new one
    * if this node has built, or gets to. Otherwise the one that another node begins, which is waited for.
    */
  private def succeed: F[Backend.Tenure] =
    stage.get.flatMap:
      case built: Stage.Built => handOver(built).recoverWith(rejoined)
      case _                  =>
        givingUp(node.awaitBuild *> joined.flatMap(joined => build.whenA(joined.isEmpty))) *>
          joined.flatMap(_.fold(succeed)(F.pure))

  /** Takes the store over once the version before let go of it, which it waits for no longer than
    * [[Store.Settings.handover]], so that nobody of it is refused a write. What it appends until then is folded before
    * the takeover, which every append waits for.
    */
  private def handOver(built: Stage.Built): F[Backend.Tenure] =
    for
      vacated <- since.fold(F.pure(true))(vacating(_, built.due))
      _ <- approach(built.due)
      judged <- judge(built.judged)
      tenure <- takeOver(built.copy(judged = judged), vacated)
    yield tenure

  /** Waits until no store that was opened in the tenure `before` is open anymore, and keeps `readModels` at the head
    * meanwhile. True if none is, and false if the limit passed.
    */
  private def vacating(before: Backend.Tenure, readModels: List[Backend.ReadModel]): F[Boolean] =
    val following: F[Nothing] = (readModels.traverse_(catchUp(_)) *> F.sleep(settings.poll)).foreverM
    backend
      .occupied(before.number)
      .flatMap:
        case false                                      => F.pure(true)
        case true if settings.handover <= Duration.Zero => F.pure(false)
        case true                                       =>
          signal(Signal.Startup.Waiting(before.number, settings.handover)) *>
            backend
              .vacated(before.number)
              .as(true)
              .race(F.sleep(settings.handover).as(false))
              .race(following)
              .map(_.merge.merge)

  /** `building`, which gives up what was built and the right to build unless it succeeds. */
  private def givingUp(building: F[Unit]): F[Unit] =
    building.guaranteeCase(outcome => giveUp.unlessA(outcome.isSuccess))

  /** Drops every version that never became current, and gives up the right to build. Nothing goes on with what was
    * built, and it may hold the values of someone who is erased next. If another node builds, it is that one's.
    */
  private val giveUp: F[Unit] =
    stage.set(Stage.Waiting) *>
      node.takeBuild
        .flatMap: building =>
          writing.versions.flatMap(versions => writing.transaction(discard(_, versions))).whenA(building)
        .voidError *> node.endBuild.voidError

  /** Gives up unless it was opened: then its application version holds the store, and there is nothing left of the
    * build.
    */
  private val release: F[Unit] = stage.get.flatMap:
    case Stage.Opened(_)                      => F.unit
    case Stage.Waiting | Stage.Built(_, _, _) => giveUp

  /** Drops those of the stored `versions` in `transaction` that aren't current: what a start left half built. */
  private def discard(transaction: Backend.Transaction[F], versions: List[Backend.Version]): F[Unit] =
    versions.filterNot(_.current).traverse_(version => transaction.discard(version.id))

  /** Refuses a start for what the store holds, before it changes anything: as a [[Defect.Retagged]] or a
    * [[Defect.Unversioned]]. Answers up to where it judged the events.
    */
  private val check: F[Position] =
    judge(Position.start) <* writing.versions.flatMap(unversioned(_).traverse_(F.raiseError[Unit]))

  /** Judges the events that follow `judged`, and answers up to where it did. */
  private def judge(judged: Position): F[Position] =
    for
      head <- writing.head
      eventTypes <- writing.eventTypes
      _ <- refuseRetagged(eventTypes)(writing.read(_, after = judged, upTo = head))
    yield head

  /** Builds every declared version that isn't current, now that this node has the right to. Its writes are refused once
    * another version took the store over. What an earlier start left half built is dropped first, whatever its
    * declaration was, because it may hold values that were erased since. A version that is current, but that nobody
    * kept up, is caught up. All of them are at the head then, but for what was appended while the last one was caught
    * up. Nothing that the application version before goes on with is touched. If another node of this version takes the
    * store over meanwhile, nothing is left to build.
    *
    * Refuses a start before it builds anything, as [[check]] does, or as a [[Defect.InUse]].
    */
  private val build: F[Unit] =
    val building = for
      // An import holds a store that no version holds yet, and what it brings has to be judged and built
      _ <- backend.takingOver(_ => F.unit).whenA(since.isEmpty)
      judged <- check
      // Before the first event is folded, as an erasure that is handled from here on may miss what is built of it
      registry <- writing.registry
      versions <- writing.versions
      due = Due.among(declared, versions)
      _ <- writing.transaction: transaction =>
        discard(transaction, versions) *> due.lacking.traverse_(transaction.register)
      _ <- due.stale.traverse_(catchUp(_))
      _ <- due.lacking.traverse_ : readModel =>
        catchUp(readModel, (reached, head) => signal(Signal.Startup.BuildProgress(readModel.id, reached, head))) *>
          // Only now that it has its rows, as an index is filled faster than it is kept up
          writing.transaction(_.index(readModel))
      _ <- approach(due.lacking ++ due.stale)
      // Once more, as a build may take long, and what is left to judge holds up every append
      judged <- judge(judged)
      erased = registry.get(erasure).fold(Position.start)(_.checkpoint)
      _ <- stage.set(Stage.Built(due.lacking ++ due.stale, judged, erased))
    yield ()
    building.recoverWith(rejoined.andThen(_.void))

  /** Catches `readModel` up to the head, handing `progress` where each batch moved its checkpoint to, and that head. */
  private def catchUp(
      readModel: Backend.ReadModel,
      progress: (Position, Position) => F[Unit] = (_, _) => F.unit
  ): F[Unit] =
    writing.head.flatMap(head => commits.catchUpTo(readModel, head, settings.batch, progress(_, head)))

  /** Catches `readModels` up again until none is more than a batch behind the head, so that little is left to fold
    * while every append waits for the takeover. It stops as well once they don't get any closer, as while events are
    * appended faster than they are folded.
    */
  private def approach(readModels: List[Backend.ReadModel]): F[Unit] =
    def closer(than: Long): F[Unit] =
      for
        head <- writing.head
        checkpoints <- readModels.traverse(commits.checkpoint)
        behind = checkpoints.map(head.value - _.value).maxOption.getOrElse(0L)
        _ <- (readModels.traverse_(catchUp(_)) *> closer(than = behind))
          .whenA(behind > settings.batch && behind < than)
      yield ()
    closer(than = Long.MaxValue)

  /** Takes the store over in one transaction, which no other one runs beside, now that everything is `built`: folds
    * what was appended since, makes every declared version current, registers the erasure runner and the automations,
    * records the taggings, frees the runner lock and begins the tenure. If any of it fails, none of it happened. It
    * goes by what is stored when it begins, and never by what this node remembers to have built. Whether the version
    * before had `vacated` the store is only reported.
    */
  private def takeOver(built: Stage.Built, vacated: Boolean): F[Backend.Tenure] =
    writing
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
          _ <- due.lacking.traverse_ : readModel =>
            // It has its indexes, unless another node started over with it since this one built it
            transaction.index(readModel) *> transaction.replace(readModel)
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
          Signal.Startup.TakenOver(tenure.number, vacated) :: undeclared.map(
            Signal.Startup.Undeclared(_)
          ) ++ due.lacking.map(_.id).map(Signal.Startup.Built(_))
        )
      .flatMap((tenure, reported) => reported.traverse_(signal).as(tenure))

  /** From where on the erasure runner has to erase again what it erased already, if it has to, now that the read models
    * that were `due` are taken over: whatever it erased since the build began, which those that were built may have
    * missed, and whatever it ever erased, if one is stale, as no erasure reached it while nobody kept it up.
    */
  private def erasingAgain(due: Due, built: Stage.Built): Option[Position] =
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
  /** Prepares the application version that `model` declares to hold the store behind `backend`, as far as it can be
    * without the version that holds it noticing: if this node gets the right to build, it builds, and otherwise it only
    * checks what it can. Unless it is opened, what it built is dropped once the resource is released.
    */
  def prepare[F[_]](
      backend: Backend[F],
      node: Backend.Node[F],
      model: EventModel[?, ?, ?, ?, ?, ?, ?],
      declared: List[Backend.ReadModel],
      reveal: Encryption.Reveal[F],
      settings: Store.Settings,
      signal: Signal => F[Unit]
  )(using F: Async[F]): Resource[F, Takeover[F]] =
    val version = Fingerprint.application(model, backend.format)
    def holds(held: Option[Backend.Tenure]): Boolean = held.exists(_.version == version)
    val takeover =
      for
        found <- tenure(backend)
        building <- if holds(found) then F.pure(false) else node.takeBuild
        // Once more, as another node may have taken the store over before it gave up the right to build
        since <- if building then tenure(backend) else F.pure(found)
        writing <- Tenured.building(backend, since)
        stage <- Ref.of[F, Stage](Stage.Waiting)
        opening <- Mutex[F]
      yield (
        building,
        holds(since),
        Takeover(
          backend,
          node,
          model,
          declared,
          reveal,
          settings,
          signal,
          version,
          since,
          writing,
          stage,
          opening
        )
      )
    Resource
      .eval(takeover)
      .flatMap: (building, holding, takeover) =>
        val prepare = if building then takeover.build else takeover.check.void
        if holding then Resource.eval(node.endBuild.whenA(building)).as(takeover)
        else
          Resource
            .onFinalize(takeover.release)
            .evalMap(_ => prepare)
            .as(takeover)

  /** The tenure that holds the store behind `backend`, if one does. */
  private def tenure[F[_]](backend: Backend[F]): F[Option[Backend.Tenure]] = backend.transaction(_.tenure)

  /** How far a node got that is to open a store which another application version holds, or none. */
  private enum Stage:
    /** It built nothing. */
    case Waiting

    /** It has the right to build, and built everything. What a takeover has to know of that are the read models that
      * were `due`, which nobody keeps up, the position up to which every event was `judged` by its tags, and the one up
      * to which the erasure runner had `erased` before anything was revealed.
      */
    case Built(due: List[Backend.ReadModel], judged: Position, erased: Position)

    /** Its application version holds the store in `tenure`. */
    case Opened(tenure: Backend.Tenure)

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
