package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.EventModel
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import zio.Exit
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about a new application version whose Grimm brings a migration of its own tables:
  * preparing it leaves the store alone, and opening it migrates, builds and takes the store over, once the version
  * before let go (ADR 0059). What a real migration does to the tables is up to each backend, so this one only pretends.
  */
object Upgrades:
  import Deploys.Next
  import Deploys.versions
  import Handovers.eventually
  import Handovers.opened
  import Handovers.pending
  import Takeovers.*

  /** What a release does that asks for something else than it may before the migration. */
  val premature: Throwable = IllegalStateException("The tables are those of an older release")

  /** `backend` as a release of Grimm opens it that has one migration more than its tables, until one of its takeovers
    * ran `migration`, as `migrated` says. That changes nothing which the release before reads or writes, so the nodes
    * of that one go on over `backend` itself. Until then, nothing works but what a backend offers on outdated tables.
    */
  final class Ahead(backend: Backend[Task], migrated: Ref[Boolean], migration: Task[Unit]) extends Forwarding(backend):
    private def afterwards[A](task: Task[A]): Task[A] = ZIO.fail(premature).unlessZIO(migrated.get) *> task

    override val format: Int = backend.format + 1
    override val outdated: Task[Boolean] = migrated.get.map(!_)
    override val head: Task[Position] = afterwards(backend.head)
    override val versions: Task[List[Backend.Version]] = afterwards(backend.versions)
    override val registry = afterwards(backend.registry)
    override val eventTypes: Task[List[Backend.EventType]] = afterwards(backend.eventTypes)
    override def read(query: Query, after: Position, upTo: Position) =
      Stream.exec(afterwards(ZIO.unit)) ++ backend.read(query, after, upTo)
    override def rows(id: ReadModel.Id, keys: List[List[String]]) = afterwards(backend.rows(id, keys))
    override def releaseRunnerLock(node: UUID) = afterwards(backend.releaseRunnerLock(node))
    override def runnerLockHolder(at: Instant) = afterwards(backend.runnerLockHolder(at))
    override def transaction[A](body: Backend.Transaction[Task] => Task[A]) = afterwards(backend.transaction(body))
    override def appending[A](body: Backend.Appending[Task] => Task[A]) = afterwards(backend.appending(body))

    override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) =
      backend.takingOver: transaction =>
        for
          before <- migrated.get
          migrating <- Ref.make(before)
          result <- body(Migrating(transaction, migrating, migration))
          // The last thing it does, so it is only migrated if nothing of it failed
          _ <- migrating.get.flatMap(migrated.set)
        yield result

  /** `transaction` as [[Ahead]] offers it, which has migrated the tables as `migrated` says. */
  final class Migrating(transaction: Backend.TakingOver[Task], migrated: Ref[Boolean], migration: Task[Unit])
      extends Forwarding.TakingOver(transaction):
    private def afterwards[A](task: Task[A]): Task[A] = ZIO.fail(premature).unlessZIO(migrated.get) *> task

    override val migrate: Task[Unit] = (migration *> migrated.set(true)).unlessZIO(migrated.get).unit
    override val head: Task[Position] = afterwards(transaction.head)
    override val versions: Task[List[Backend.Version]] = afterwards(transaction.versions)
    override val registry = afterwards(transaction.registry)
    override val eventTypes: Task[List[Backend.EventType]] = afterwards(transaction.eventTypes)
    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]) =
      afterwards(transaction.events(query, after, upTo, limit))
    override def register(readModel: Backend.ReadModel) = afterwards(transaction.register(readModel))
    override def discard(id: ReadModel.Id) = afterwards(transaction.discard(id))
    override def begin(version: Fingerprint) = afterwards(transaction.begin(version))

  /** The database that `factory` opens, as nodes of a release open it whose Grimm brings `migration`. */
  def ahead(factory: Backend.Factory[Task], migration: Task[Unit] = ZIO.unit): Task[Backend.Factory[Task]] =
    Ref.make(false).map(migrated => factory.map(Ahead(_, migrated, migration)))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** What a node of the running version does when a member borrows the book again. */
    val borrowed = lent(loan)

    /** The kinds of `signals`, each once, in the order they were reported. */
    def steps(signals: List[Signal]): List[String] = signals.collect { case signal: Product =>
      signal.productPrefix
    }.distinct

    /** Which of `signals` say that a tenure began, or was waited for. */
    def tenures(signals: List[Signal]): List[Signal] = signals.filter:
      case _: (Signal.Startup.Waiting | Signal.Startup.Migrated | Signal.Startup.TakenOver) => true
      case _                                                                                => false

    /** Whether the tables of the store that `factory` opens are still those of the release before. */
    def outdated(factory: Backend.Factory[Task]): Task[Boolean] = factory.backend.use(_.outdated)

    /** Imports a history of two loans over `factory`. */
    def importing(factory: Backend.Factory[Task]): Task[Unit] =
      val history = Stream(List.fill(2)(Imported(borrowed, recorded = Instant.EPOCH, metadata = "ada")))
      Import[Task](model, factory, since = Instant.EPOCH)(history)

    /** `release` is refused as `refusal` says once it is opened, over what `change` makes of its database. Nothing is
      * migrated by then, and the running version goes on.
      */
    def refused[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](name: String)(
        release: X,
        change: Backend.Factory[Task] => Backend.Factory[Task] = identity
    )(refusal: PartialFunction[Throwable, Any]) =
      on(name): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed("ada")(borrowed) *> store.settle
            upgraded <- ahead(factory)
            before <- contents(factory)
            refused <- Store[Task](release, change(upgraded), impatient).use_.either
            after <- contents(factory)
            outdated <- outdated(upgraded)
            appended <- store.seed("ada")(borrowed).exit
          yield assertTrue(refused.left.exists(refusal.isDefinedAt), after == before, outdated, appended.isSuccess)

    val inUse = Defect.InUse("view_notes", NonEmptyList.one("report"))

    suite("Upgrades")(
      on("preparing changes nothing, and opening migrates, builds and takes over with every change in between"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            upgraded <- ahead(factory)
            running <- opened(Store[Task](model, factory))

            /** Lends the book once more, and says how often it was lent then. */
            lending = running.store.execute(lend)(loan, "ada").accepted *> running.store.get(Popularity, "emma")
            first <- lending
            before <- contents(factory)
            (after, prepared, second, read) <- Store
              .prepare[Task](Next.model, upgraded, signals = record)
              .use: prepared =>
                for
                  after <- contents(factory)
                  reported <- recorded
                  second <- lending
                  _ <- running.close
                  next <- prepared.open
                  read <- next.get(Next.Popularity, "emma") <*> next.get(Next.Guestbook, "ada")
                yield (after, reported, second, read)
            versions <- versions(factory)
            reported <- recorded
          yield assertTrue(
            after == before,
            prepared == List(Signal.Startup.Postponed),
            List(first, second) == List(1, 2),
            read == (2, Some(loan.note)),
            versions == Set(Next.Popularity.id -> true, Next.Guestbook.id -> true),
            steps(reported) == List("Postponed", "Migrated", "BuildProgress", "TakenOver", "Built")
          )
      ,
      on("a prepared release that is given up leaves everything as it was, and the running version goes on"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed("ada")(borrowed) *> store.settle
            upgraded <- ahead(factory)
            before <- contents(factory)
            _ <- Store.prepare[Task](Next.model, upgraded).use_
            after <- contents(factory)
            outdated <- outdated(upgraded)
            appended <- store.seed("ada")(borrowed).exit
          yield assertTrue(after == before, outdated, appended.isSuccess),
      on("nothing is migrated before every store of the running version is closed"): factory =>
        for
          (record, recorded) <- Conformance.recording
          upgraded <- ahead(factory)
          running <- opened(Store[Task](model, factory))
          (waiting, waited, count) <- Store
            .prepare[Task](Next.model, upgraded, signals = record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(tenures(_).nonEmpty))
                waiting <- pending(opening)
                waited <- outdated(upgraded)
                _ <- running.store.seed("ada")(borrowed) *> running.close
                next <- opening.join
                count <- next.get(Next.Popularity, "emma")
              yield (waiting, waited, count)
          reported <- recorded
        yield assertTrue(
          waiting,
          waited,
          count == 1,
          tenures(reported) == List(
            Signal.Startup.Waiting(tenure = 1, limit = 1.minute),
            Signal.Startup.Migrated(tenure = 2, vacated = true),
            Signal.Startup.TakenOver(tenure = 3, vacated = true)
          )
        ),
      on("a running version that never closes is refused from the migration on, while the next one still builds"):
        factory =>
          Store[Task](model, factory).use: store =>
            val lending = store.seed("ada")(borrowed)
            for
              (record, recorded) <- Conformance.recording
              during <- Promise.make[Nothing, Exit[Throwable, Unit]]
              _ <- lending
              // Once right before the migration, and once after it
              upgraded <- ahead(factory).flatMap:
                Deploys.interleaved(_)(written = lending.exit.flatMap(during.succeed), built = lending)
              count <- Store[Task](Next.model, upgraded, impatient, record).use(_.get(Next.Popularity, "emma"))
              during <- during.await
              after <- lending.exit
              reported <- recorded
            yield assertTrue(
              count == 2,
              during == Exit.fail(Defect.Replaced(tenure = 1, by = 2)),
              after == Exit.fail(Defect.Replaced(tenure = 1, by = 3)),
              tenures(reported) == List(
                Signal.Startup.Migrated(tenure = 2, vacated = false),
                Signal.Startup.TakenOver(tenure = 3, vacated = true)
              )
            )
      ,
      on("a migration that fails changes nothing, and can be tried again while the running version goes on"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed("ada")(borrowed) *> store.settle
            fails <- Ref.make(true)
            upgraded <- ahead(factory, migration = ZIO.fail(Deploys.broken).whenZIO(fails.getAndSet(false)).unit)
            before <- contents(factory)
            (failed, after, appended, count) <- Store
              .prepare[Task](Next.model, upgraded, impatient)
              .use: prepared =>
                for
                  failed <- prepared.open.exit
                  after <- contents(factory)
                  appended <- store.seed("ada")(borrowed).exit
                  count <- prepared.open.flatMap(_.get(Next.Popularity, "emma"))
                yield (failed, after, appended, count)
          yield assertTrue(failed == Exit.fail(Deploys.broken), after == before, appended.isSuccess, count == 2),
      suite("A start that is refused is refused before anything is migrated")(
        refused("if a read model changed without a new version")(Refused.unversioned) { case _: Defect.Unversioned =>
          ()
        },
        refused("if the tags of an event type changed")(Refused.retagged) { case _: Defect.Retagged => () },
        refused("if an event of its type would be tagged otherwise")(Loans.moved) { case _: Defect.Retagged => () },
        refused("if something else depends on what the takeover would drop")(
          Next.model,
          Deploys.takingOver(_): transaction =>
            new Forwarding.TakingOver(transaction):
              override def register(readModel: Backend.ReadModel) = ZIO.fail(inUse)
        ) { case `inUse` => () }
      ),
      on("of several nodes that open at once, one migrates and builds, and the others share the store"): factory =>
        for
          (record, recorded) <- Conformance.recording
          upgraded <- ahead(factory)
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          node = Store.prepare[Task](Next.model, upgraded, signals = record)
          prepared <- ZIO.foreach(List.range(0, 3))(_ => opened(node))
          stores <- ZIO.foreachPar(prepared)(_.store.open)
          _ <- ZIO.foreachDiscard(stores)(_.seed("ada")(borrowed))
          counts <- ZIO.foreach(stores)(_.get(Next.Popularity, "emma"))
          _ <- ZIO.foreachDiscard(prepared)(_.close)
          reported <- recorded
        yield assertTrue(
          counts == List(4, 4, 4),
          tenures(reported) == List(
            Signal.Startup.Migrated(tenure = 2, vacated = true),
            Signal.Startup.TakenOver(tenure = 3, vacated = true)
          )
        ),
      on("if the node that migrated dies while it builds, one that was prepared before builds anew and takes over"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            upgraded <- ahead(factory)
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            began <- Promise.make[Nothing, Unit]
            stuck <- Deploys.interleaved(Deploys.keeping(upgraded))(written = began.succeed(()) *> ZIO.never)
            (waiting, count) <- Store
              .prepare[Task](Next.model, upgraded, signals = record)
              .use: prepared =>
                for
                  first <- Store[Task](Next.model, stuck).use_.fork
                  _ <- began.await
                  opening <- prepared.open.fork
                  waiting <- pending(opening)
                  _ <- first.interrupt
                  next <- opening.join
                  count <- next.get(Next.Popularity, "emma")
                yield (waiting, count)
            versions <- versions(factory)
            reported <- recorded
          yield assertTrue(
            waiting,
            count == 1,
            versions == Set(Next.Popularity.id -> true, Next.Guestbook.id -> true),
            tenures(reported) == List(Signal.Startup.TakenOver(tenure = 3, vacated = true))
          )
      ,
      on("a node that starts after another one migrated and died finds nothing built, and builds as it is prepared"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            upgraded <- ahead(factory)
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            dead <- Deploys.interleaved(Deploys.keeping(upgraded))(written = ZIO.fail(Deploys.broken))
            failed <- Store[Task](Next.model, dead).use_.exit
            (prepared, count) <- Store
              .prepare[Task](Next.model, upgraded, signals = record)
              .use(prepared => recorded <*> prepared.open.flatMap(_.get(Next.Popularity, "emma")))
          yield assertTrue(failed == Exit.fail(Deploys.broken), steps(prepared) == List("BuildProgress"), count == 1)
      ,
      on("if a build fails after the migration, the next release takes over, but none that was prepared before"):
        factory =>
          for
            upgraded <- ahead(factory)
            running <- opened(Store[Task](model, factory))
            _ <- running.store.seed("ada")(borrowed)
            (failed, again, overtaken) <- (
              Store.prepare[Task](Next.unbuildable, upgraded, impatient),
              Store.prepare[Task](later, upgraded, impatient)
            ).tupled.use: (unbuildable, other) =>
              unbuildable.open.either <*> unbuildable.open.either <*> other.open.exit
            refused <- running.store.seed("ada")(borrowed).exit
            count <- Store[Task](Next.model, upgraded).use(_.get(Next.Popularity, "emma"))
            tenure <- tenure(factory)
            _ <- running.close
          yield assertTrue(
            List(failed, again).forall(_.left.exists { case _: Defect.Unfoldable => true; case _ => false }),
            overtaken == Exit.fail(Defect.Overtaken(by = 2)),
            refused == Exit.fail(Defect.Replaced(tenure = 1, by = 2)),
            count == 1,
            tenure.map(_.number) == Some(3L)
          )
      ,
      on("a new store has nothing to migrate, so it is created and built as it is prepared"): factory =>
        for
          (record, recorded) <- Conformance.recording
          _ <- importing(factory)
          (built, prepared, count) <- Store
            .prepare[Task](model, factory, signals = record)
            .use(prepared => (versions(factory) <*> recorded) <*> prepared.open.flatMap(_.get(Popularity, "emma")))
        yield assertTrue(
          built == Set(Popularity.id -> false, Guestbook.id -> false),
          steps(prepared) == List("BuildProgress"),
          count == 2
        ),
      suite("A history")(
        on("can be imported into a store that an older release left without opening it, which migrates it"): factory =>
          for
            upgraded <- ahead(factory)
            _ <- importing(upgraded)
            outdated <- outdated(upgraded)
            count <- Store[Task](model, upgraded).use(_.get(Popularity, "emma"))
          yield assertTrue(!outdated, count == 2),
        on("isn't imported into a store that the version before holds, which migrates nothing"): factory =>
          for
            upgraded <- ahead(factory)
            (refused, appended) <- Store[Task](model, factory).use: store =>
              importing(upgraded).exit <*> store.seed("ada")(borrowed).exit
            outdated <- outdated(upgraded)
          yield assertTrue(
            refused == Exit.fail(Defect.Unimportable("it was opened before")),
            appended.isSuccess,
            outdated
          )
      )
    ) @@ TestAspect.timeout(Handovers.limit)
