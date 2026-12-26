package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Mutex
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Chunk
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
  * If Grimm's own tables are those of an older release, the version that holds the store may still use them. So
  * preparing leaves all of it alone, and it is opened that migrates and builds, once that version let go (ADR 0059).
  *
  * Every event it folds is revealed through `reveal`. What it builds and takes over is reported to `signal`.
  *
  * @param node
  *   this node, as the other nodes of the store see it
  * @param since
  *   the tenure that held the store when this version was prepared, if one did, or the one that this version began
  *   since when it migrated the tables. It takes the store over from no other one: whatever took it over since was
  *   started later, or won against this one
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
    since: Ref[F, Option[Backend.Tenure]],
    writing: Backend[F],
    stage: Ref[F, Takeover.Stage],
    opening: Mutex[F]
)(using F: Async[F]):
  import Takeover.*

  private val erasure: RunnerId.Erasure = ErasureRunner.id(model.erasing)

  private val commits: Commits[F] = Commits(writing, declared, reveal)

  /** The tenure in which this application version holds the store, or none while `since` still does, or the one that
    * another node of this version began since when it migrated the tables. Refused as a [[Defect.Overtaken]] if yet
    * another version took the store over.
    */
  private val joined: F[Option[Backend.Tenure]] = (backend.tenure, since.get).flatMapN:
    case (Some(held), _) if held.version == version         => F.pure(Some(held))
    case (held, since) if held == since                     => F.pure(None)
    case (Some(held), _) if held.version == version.unbuilt => since.set(Some(held)).as(None)
    case (held, _)                                          => F.raiseError(Defect.Overtaken(held.fold(0L)(_.number)))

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
    *
    * It can be cancelled until its application version holds the store, and not from then on: this node occupies the
    * tenure then, and gives up the right to build, or the others would wait for it for good.
    */
  val open: F[Backend.Tenure] = opening.lock.surround:
    stage.get.flatMap:
      case Stage.Opened(tenure) => F.pure(tenure)
      case _                    =>
        F.uncancelable: poll =>
          poll(joined.flatMap(_.fold(succeed)(F.pure))).flatTap: tenure =>
            // A node that lost what it holds here is right to serve all the same: it is only not waited for
            stage.set(Stage.Opened(tenure)) *> node.occupy(tenure.number).voidError *> node.endBuild.voidError

  /** The tenure in which this application version holds the store, which `since` held when it was asked for: a new one
    * if this node has built, or gets to. Otherwise the one that another node begins, which is waited for.
    */
  private def succeed: F[Backend.Tenure] =
    stage.get.flatMap:
      case Stage.Built(build) => handOver(build).recoverWith(rejoined)
      case _                  =>
        givingUp(node.awaitBuild *> joined.flatMap(joined => build.whenA(joined.isEmpty))) *>
          joined.flatMap(_.fold(succeed)(F.pure))

  /** Takes the store over once the version before let go of it, which it waits for no longer than
    * [[Store.Settings.handover]], so that nobody of it is refused a write. What it appends until then is folded before
    * the takeover, which every append waits for.
    */
  private def handOver(build: Build): F[Backend.Tenure] =
    for
      vacated <- vacating(build.due.all)
      _ <- approach(build.due.all)
      judged <- judge(build.judged)
      tenure <- takeOver(build.copy(judged = judged), vacated)
    yield tenure

  /** Waits until no store that was opened in the tenure `since` is open anymore, and keeps `readModels` at the head
    * meanwhile. True if none is, and false if the limit passed. If no version ever held the store, only an import may
    * write to it, which is waited for without a limit.
    */
  private def vacating(readModels: List[Backend.ReadModel]): F[Boolean] =
    val following: F[Nothing] = (readModels.traverse_(catchUp(_)) *> F.sleep(settings.poll)).foreverM
    since.get.flatMap(_.fold(backend.idle.as(true)): before =>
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
                .map(_.merge.merge))

  /** Brings Grimm's own tables to this release's once the version before let go of the store, which it waits for as
    * [[handOver]] does, and begins the build and a tenure in the same transaction. So that version is refused every
    * write from then on, and never writes to tables it doesn't know. This version is only `unbuilt` in that tenure, so
    * no node of it takes the store for its own and serves read models that aren't there.
    *
    * An older release can't open the store anymore once this commits. So a start that would be refused before it builds
    * anything, as [[begin]] says, is refused before that, and leaves the tables as they were.
    */
  private val migrate: F[Build] =
    for
      vacated <- vacating(readModels = Nil)
      (tenure, build) <- writing.takingOver: transaction =>
        for
          _ <- transaction.migrate
          judged <- transaction.head
          eventTypes <- transaction.eventTypes
          _ <- refuseRetagged(eventTypes)(events(transaction, after = Position.start, upTo = judged))
          versions <- transaction.versions
          _ <- refuseUnversioned(versions)
          registry <- transaction.registry
          due <- register(transaction, versions)
          tenure <- transaction.begin(version.unbuilt)
        yield (tenure, Build(due, judged, erased(registry)))
      _ <- since.set(Some(tenure))
      _ <- signal(Signal.Startup.Migrated(tenure.number, vacated))
    yield build

  /** `building`, which gives up what was built and the right to build unless it succeeds. */
  private def givingUp(building: F[Unit]): F[Unit] =
    building.guaranteeCase(outcome => giveUp.unlessA(outcome.isSuccess))

  /** Drops every version that never became current, and gives up the right to build. Nothing goes on with what was
    * built, and it may hold the values of someone who is erased next. If another node builds, it is that one's. If the
    * tables are still those of an older release, nothing was built.
    */
  private val giveUp: F[Unit] =
    stage.set(Stage.Waiting) *>
      (node.takeBuild, backend.outdated)
        .flatMapN: (building, outdated) =>
          writing.versions
            .flatMap(versions => writing.transaction(discard(_, versions)))
            .whenA(building && !outdated)
        .voidError *> node.endBuild.voidError

  /** Gives up unless it was opened: then its application version holds the store, and there is nothing left of the
    * build.
    */
  private val release: F[Unit] = stage.get.flatMap:
    case Stage.Opened(_)                => F.unit
    case Stage.Waiting | Stage.Built(_) => giveUp

  /** Drops those of the stored `versions` in `transaction` that aren't current: what a start left half built. */
  private def discard(transaction: Backend.Transaction[F], versions: List[Backend.Version]): F[Unit] =
    versions.filterNot(_.current).traverse_(version => transaction.discard(version.id))

  /** Refuses a start for what the store holds, before it changes anything: as a [[Defect.Retagged]] or a
    * [[Defect.Unversioned]]. Answers up to where it judged the events.
    */
  private val check: F[Position] = judge(Position.start) <* writing.versions.flatMap(refuseUnversioned)

  /** Judges the events that follow `judged`, and answers up to where it did. */
  private def judge(judged: Position): F[Position] =
    for
      head <- writing.head
      eventTypes <- writing.eventTypes
      _ <- refuseRetagged(eventTypes)(writing.read(_, after = judged, upTo = head))
    yield head

  /** Begins a build beside whatever runs. Refuses a start before it builds anything, as [[check]] does, or as a
    * [[Defect.InUse]].
    */
  private val begin: F[Build] =
    for
      // An import holds a store that no version holds yet, and what it brings has to be judged and built
      _ <- since.get.flatMap(since => backend.idle.whenA(since.isEmpty))
      judged <- check
      registry <- writing.registry
      versions <- writing.versions
      due <- writing.transaction(register(_, versions))
    yield Build(due, judged, erased(registry))

  /** Registers every declared version in `transaction` that isn't current among the stored `versions`, so that it can
    * be built, and answers what is due. What an earlier start left half built is dropped first, whatever its
    * declaration was, because it may hold values that were erased since.
    */
  private def register(transaction: Backend.Transaction[F], versions: List[Backend.Version]): F[Due] =
    val due = Due.among(declared, versions)
    discard(transaction, versions) *> due.lacking.traverse_(transaction.register).as(due)

  /** Builds every declared version that isn't current, now that this node has the right to. Its writes are refused once
    * another version took the store over. A version that is current, but that nobody kept up, is caught up. All of them
    * are at the head then, but for what was appended while the last one was caught up.
    *
    * Nothing that the application version before goes on with is touched, unless the tables are outdated: then they are
    * migrated first, once that version let go. That is asked only now, as the node that had the right to build before
    * this one may have done it. If another node of this version takes the store over meanwhile, nothing is left to
    * build.
    */
  private val build: F[Unit] =
    val building = for
      build <- backend.outdated.ifM(migrate, begin)
      _ <- build.due.kept.traverse_(catchUp(_))
      _ <- build.due.lacking.traverse_ : readModel =>
        catchUp(readModel, (reached, head) => signal(Signal.Startup.BuildProgress(readModel.id, reached, head))) *>
          // Only now that it has its rows, as an index is filled faster than it is kept up
          writing.transaction(_.index(readModel))
      _ <- approach(build.due.all)
      // Once more, as a build may take long, and what is left to judge holds up every append
      judged <- judge(build.judged)
      _ <- stage.set(Stage.Built(build.copy(judged = judged)))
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

  /** Takes the store over in one transaction, which no other one runs beside, now that `build` is done: folds what was
    * appended since, makes every declared version current, registers the erasure runner and the automations, records
    * the taggings, frees the runner lock and begins the tenure. If any of it fails, none of it happened. It goes by
    * what is stored when it begins, and never by what this node remembers to have built. Whether the version before had
    * `vacated` the store is only reported.
    */
  private def takeOver(build: Build, vacated: Boolean): F[Backend.Tenure] =
    writing
      .takingOver: transaction =>
        for
          head <- transaction.head
          eventTypes <- transaction.eventTypes
          // The events up to `judged` were judged already, by taggings that only change with the tenure
          _ <- refuseRetagged(eventTypes)(events(transaction, after = build.judged, upTo = head))
          versions <- transaction.versions
          registry <- transaction.registry
          due = Due.among(declared, versions)
          _ <- due.all.traverse_ : readModel =>
            checkpoint(versions, registry, readModel)
              .liftTo[F]
              .flatMap(commits.catchUpTo(transaction)(readModel, _, head, settings.batch))
          _ <- due.lacking.traverse_ : readModel =>
            // It has its indexes, unless another node started over with it since this one built it
            transaction.index(readModel) *> transaction.replace(readModel)
          _ <- transaction.maintain(declared)
          automations = model.automations.map(_.name)
          swaps = Registry.erasure(registry, erasure, erasingAgain(due, build)).toList ++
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
  private def erasingAgain(due: Due, build: Build): Option[Position] =
    if due.stale.nonEmpty then Some(Position.start) else Option.when(due.lacking.nonEmpty)(build.erased)

  /** Up to where the erasure runner erased, as the `registry` says. A build reads that before it folds the first event,
    * as an erasure that is handled from there on may miss what is built of it.
    */
  private def erased(registry: Map[RunnerId, Backend.Registration]): Position =
    registry.get(erasure).fold(Position.start)(_.checkpoint)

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

  /** Refuses the declared read models whose current version, among the stored `versions`, has another fingerprint, as a
    * [[Defect.Unversioned]]. One that isn't current is dropped and built anew, whatever it has.
    */
  private def refuseUnversioned(versions: List[Backend.Version]): F[Unit] =
    val fingerprints = versions.filter(_.current).map(version => version.id -> version.fingerprint).toMap
    NonEmptyList
      .fromList(declared.filter(readModel => fingerprints.get(readModel.id).exists(_ != readModel.fingerprint)))
      .traverse_(changed => F.raiseError(Defect.Unversioned(changed.map(_.id))))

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

  /** The events that `query` selects in `transaction` after `after` and up to `upTo`, a batch at a time. */
  private def events(transaction: Backend.Transaction[F], after: Position, upTo: Position)(
      query: Query
  ): Stream[F, StoredEvent] =
    Stream.unfoldChunkEval(Option(after)):
      case None        => F.pure(None)
      case Some(after) =>
        transaction
          .events(query, after, upTo, limit = Some(settings.batch))
          .map: events =>
            // A short batch is the last one
            val next = if events.size < settings.batch then None else events.lastOption.map(_.position)
            Some(Chunk.from(events) -> next)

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
    * checks what it can. If the tables are outdated, it does neither, and says so. Unless it is opened, what it built
    * is dropped once the resource is released.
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
        outdated <- backend.outdated
        found <- backend.tenure
        building <- if outdated || holds(found) then F.pure(false) else node.takeBuild
        // Once more, as another node may have taken the store over before it gave up the right to build
        held <- if building then backend.tenure else F.pure(found)
        since <- Ref.of(held)
        writing <- Tenured.building(backend, since.get)
        stage <- Ref.of[F, Stage](Stage.Waiting)
        opening <- Mutex[F]
      yield (
        outdated,
        building,
        holds(held),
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
      .flatMap: (outdated, building, holding, takeover) =>
        val prepare =
          if outdated then signal(Signal.Startup.Postponed)
          else if building then takeover.build
          else takeover.check.void
        if holding then Resource.eval(node.endBuild.whenA(building)).as(takeover)
        else
          Resource
            .onFinalize(takeover.release)
            .evalMap(_ => prepare)
            .as(takeover)

  /** How far a node got that is to open a store which another application version holds, or none. */
  private enum Stage:
    /** It built nothing. */
    case Waiting

    /** It has the right to build, and `build` is done. */
    case Built(build: Build)

    /** Its application version holds the store in `tenure`. */
    case Opened(tenure: Backend.Tenure)

  /** A build, and what a takeover has to know of it: the read models that were `due`, which nobody else keeps up, the
    * position up to which every event was `judged` by its tags, and the one up to which the erasure runner had `erased`
    * before anything was revealed.
    */
  final private case class Build(due: Due, judged: Position, erased: Position)

  /** The declared read models that have to be at the head once the store is taken over, and so are brought up to it
    * before: those `lacking` a current version, those whose current version is `stale`, because the application version
    * that holds the store doesn't declare it, so nobody keeps it up, and those that every append folds into from then
    * on, but that may be `behind`, as while they were asynchronous. An asynchronous one that was kept up goes on from
    * its checkpoint.
    */
  final private case class Due(
      lacking: List[Backend.ReadModel],
      stale: List[Backend.ReadModel],
      behind: List[Backend.ReadModel]
  ):
    /** Those that have a current version. */
    val kept: List[Backend.ReadModel] = stale ++ behind

    val all: List[Backend.ReadModel] = lacking ++ kept

  private object Due:
    /** Those of the `declared` read models that are due, given the `versions` stored. */
    def among(declared: List[Backend.ReadModel], versions: List[Backend.Version]): Due =
      val maintained = versions.filter(_.current).map(version => version.id -> version.maintained).toMap
      val (current, lacking) = declared.partition(readModel => maintained.contains(readModel.id))
      val (followed, stale) = current.partition(readModel => maintained(readModel.id))
      Due(lacking, stale, followed.filter(_.inline))
