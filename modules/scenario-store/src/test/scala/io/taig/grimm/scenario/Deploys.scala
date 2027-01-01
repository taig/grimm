package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import io.taig.grimm.Async
import io.taig.grimm.EventModel
import io.taig.grimm.Inline
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Conformance.item
import io.taig.grimm.scenario.Conformance.query
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import io.taig.otter.component.JsonComponent.*
import zio.Exit
import zio.Fiber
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

/** The part of the conformance suite about deploys: a new application version builds its read models beside the one
  * that holds the store, and then takes the store over in one transaction (ADR 0057).
  */
object Deploys:
  import Takeovers.{*, given}

  /** The next version of the application, which has a new version of each of its read models. */
  object Next:
    val Popularity = readModel(Lendings, int, version = 2, Inline)

    val Guestbook = readModel(Notes, personal(Member, string).nullable, version = 2, Async)

    val model = EventModel("Library")(events, EmptyTuple, (lend, thank), (Popularity, Guestbook), thankBorrowers)

    /** How often a book was lent, starting at ten, under the same new version. */
    val Raised =
      readModel(projection("Lendings", by = Book)(10).on(lent)((count, _) => count + 1), int, version = 2, Inline)

    /** The next version, once it changed its mind about its read models. */
    val revised = EventModel("Library")(events, EmptyTuple, (lend, thank), Raised, thankBorrowers)

    /** The next version, whose popularity no loan can be folded into. */
    val unbuildable = EventModel("Library")(
      events,
      EmptyTuple,
      (lend, thank),
      (
        Guestbook,
        readModel(projection("Lendings", by = Book)(0).on(lent)((count, _) => 1 / count), int, version = 2, Inline)
      ),
      thankBorrowers
    )

  /** The first version with its guestbook in the commit of each append. */
  object Prompt:
    val Guestbook = readModel(Notes, personal(Member, string).nullable, version = 1, Inline)

    val model = EventModel("Library")(events, EmptyTuple, (lend, thank), (Popularity, Guestbook), thankBorrowers)

  /** `backend`, on which something else happens while a start builds: once after a batch of the guestbook is `written`,
    * and once after the last read model is `built`, right before the start takes the store over.
    */
  final class Interleaved(backend: Backend[Task], written: Task[Unit], built: Task[Unit]) extends Forwarding(backend):
    override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
      for
        writes <- Ref.make(false)
        result <- backend.transaction: transaction =>
          body:
            new Forwarding.Transaction(transaction):
              override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean) =
                super.write(readModel, rows, overwrite) *> writes.set(true).when(readModel.id.name == "Notes").unit
        _ <- ZIO.whenZIO(writes.get)(written)
      yield result

    override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) = built *> backend.takingOver(body)

  /** `factory`, whose backends have `written` and `built` happen once each, as [[Interleaved]] says. */
  def interleaved(factory: Backend.Factory[Task])(
      written: Task[Any] = ZIO.unit,
      built: Task[Any] = ZIO.unit
  ): Task[Backend.Factory[Task]] =
    def once(task: Task[Any]): Task[Task[Unit]] = Ref.make(task).map(_.getAndSet(ZIO.unit).flatten.unit)
    (once(written), once(built)).mapN((written, built) => factory.map(Interleaved(_, written, built)))

  /** `factory`, whose backends change what takes a store over by `change`. */
  def takingOver(factory: Backend.Factory[Task])(
      change: Backend.TakingOver[Task] => Backend.TakingOver[Task]
  ): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) =
          backend.takingOver(transaction => body(change(transaction)))

  /** What a start fails with whose node lost the database. */
  val broken: Throwable = IllegalStateException("The connection is gone")

  /** A takeover that fails in its last step, once that is done. */
  def failing(transaction: Backend.TakingOver[Task]): Backend.TakingOver[Task] =
    new Forwarding.TakingOver(transaction):
      override def begin(version: Fingerprint) = transaction.begin(version) *> ZIO.fail(broken)

  /** `factory`, whose backends fail in the last step of a takeover, and give up nothing of what they built. */
  def dying(factory: Backend.Factory[Task]): Backend.Factory[Task] = keeping(takingOver(factory)(failing))

  /** `factory`, whose backends give up nothing of what they built, as a node does that is gone. A build that begins
    * still discards what an earlier one left, and registers its own in the same transaction.
    */
  def keeping(factory: Backend.Factory[Task]): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
          backend.transaction: transaction =>
            for
              discarding <- Ref.make(false)
              registering <- Ref.make(false)
              result <- body:
                new Forwarding.Transaction(transaction):
                  override def discard(id: ReadModel.Id) = discarding.set(true) *> transaction.discard(id)
                  override def register(readModel: Backend.ReadModel) =
                    registering.set(true) *> transaction.register(readModel)
              givingUp <- discarding.get && registering.get.negate
              _ <- ZIO.fail(broken).when(givingUp)
            yield result

  /** A node of the application version `version` on the database that `factory` opens, beside those of any store. */
  def node(factory: Backend.Factory[Task], version: String): Resource[Task, Backend.Node[Task]] =
    (factory.backend, Resource.eval(ZIO.succeed(UUID.randomUUID()))).flatMapN(_.node(_, Fingerprint.stored(version)))

  /** `factory`, whose nodes are changed by `change`. */
  def withNodes(factory: Backend.Factory[Task])(
      change: Backend.Node[Task] => Backend.Node[Task]
  ): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def node(id: UUID, version: Fingerprint): Resource[Task, Backend.Node[Task]] =
          backend.node(id, version).map(change)

  /** `factory`, and what has its nodes say that something may have been appended although nothing was. */
  def hinting(factory: Backend.Factory[Task]): Task[(Backend.Factory[Task], Task[Unit])] =
    SignallingRef
      .of[Task, Int](0)
      .map: hints =>
        val hinted = withNodes(factory): node =>
          new Forwarding.Node(node):
            override val appended = node.appended.mergeHaltL(hints.discrete.tail.void)
        (hinted, hints.update(_ + 1))

  /** `factory`, whose backends let any number of nodes build at once, as nodes do that lost their lock. */
  def unguarded(factory: Backend.Factory[Task]): Backend.Factory[Task] =
    withNodes(factory): node =>
      new Forwarding.Node(node):
        override val takeBuild: Task[Backend.Builder] = ZIO.succeed(Backend.Builder.Self)
        override def awaitBuild(accepted: Backend.Builder => Boolean): Task[Backend.Builder] = takeBuild
        override val endBuild: Task[Unit] = ZIO.unit

  /** The read model versions stored in the database `factory` opens, and whether each is current. */
  def versions(factory: Backend.Factory[Task]): Task[Set[(ReadModel.Id, Boolean)]] =
    factory.backend.use(_.versions).map(_.map(version => version.id -> version.current).toSet)

  /** What a member says about the book who `borrowed` it, as the guestbook holds it. */
  def note(member: String): Option[Personal[String, String]] = Some(Revealed(member, "for Grace"))

  /** Imports a history of three loans over `factory`. */
  def importing(factory: Backend.Factory[Task]): Task[Unit] =
    val history = Stream(List.fill(3)(Imported(borrowed, recorded = Instant.EPOCH, metadata = "ada")))
    Import[Task](model, factory, since = Instant.EPOCH)(history)

  /** What a start is refused for if something else depends on a view that it replaces. */
  val inUse: Defect.InUse = Defect.InUse("view_notes", NonEmptyList.one("report"))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** What a store appends when `member` borrows the book. */
    def borrowedBy(member: String) = lent(Lent(book = "emma", member = member, note = Revealed(member, "for Grace")))

    def shredded(member: String): Option[Personal[String, String]] = Some(Shredded(member))

    val replacing = Set(Next.Popularity.id -> true, Next.Guestbook.id -> true)

    /** The next version doesn't get to take the store over from the first one, whose node goes on as if nothing had
      * happened. Once whatever made it fail is gone, it does. It `starts` on the database it is given, runs what it is
      * given beside that once it builds, and ends as `failure` says.
      */
    def undone(name: String, failure: PartialFunction[Throwable, Any])(
        starts: (Backend.Factory[Task], Task[Unit]) => Task[Any]
    ) =
      on(name): factory =>
        // Whose runner lock another node holds all along
        val running =
          Store[Task](model, factory) <* node(factory, "library").flatMap(_.runnerLock(TenureNumber(1)))
        running.use: store =>
          for
            _ <- store.seed("ada")(borrowed)
            _ <- store.settle
            before <- contents(factory)
            building <- Promise.make[Nothing, Unit]
            started <- starts(factory, building.succeed(()).unit).either
            built <- building.isDone
            after <- contents(factory)
            _ <- store.seed("ada")(borrowed)
            _ <- store.settle
            count <- store.get(Popularity, "emma")
            read <- Store[Task](Next.model, factory, impatient).use: next =>
              next.get(Next.Popularity, "emma") <*> next.get(Next.Guestbook, "ada")
            versions <- versions(factory)
          yield assertTrue(
            started.left.exists(failure.isDefinedAt),
            built,
            after == before,
            count == 2,
            read == (2, note("ada")),
            versions == replacing
          )

    /** The next version fails as `failure` says when it asks a takeover for what `change` changes. */
    def refusing(name: String, failure: Throwable)(
        change: Backend.TakingOver[Task] => Backend.TakingOver[Task]
    ) =
      undone(name, { case raised if raised == failure => () }): (factory, building) =>
        interleaved(takingOver(factory)(change))(written = building).flatMap(Store[Task](Next.model, _, impatient).use_)

    suite("Deploys")(
      on("the running version reads and writes while the next one builds, which has every change in its read models"):
        factory =>
          Store[Task](model, factory).use: store =>
            /** Lends the book once more, and says how often it was lent then. */
            val lending = store.execute(lend)(loan, "ada").accepted *> store.get(Popularity, "emma")
            for
              _ <- lending
              counts <- Ref.make(List.empty[Int])
              serving = lending.flatMap(count => counts.update(_ :+ count))
              building <- interleaved(factory)(written = serving, built = serving)
              read <- Store[Task](Next.model, building, impatient).use: next =>
                next.get(Next.Popularity, "emma") <*> next.get(Next.Guestbook, "ada")
              counts <- counts.get
              refused <- lending.exit
            yield assertTrue(
              counts == List(2, 3),
              read == (3, note("ada")),
              refused == Exit.fail(Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(2)))
            )
      ,
      suite("A start that fails leaves everything as it was, and the next one succeeds")(
        refusing("in the last step of the takeover", broken)(failing),
        refusing("if something else depends on what the takeover would drop", inUse): transaction =>
          new Forwarding.TakingOver(transaction):
            override def replace(readModel: Backend.ReadModel) =
              if readModel.id == Next.Guestbook.id then ZIO.fail(inUse) else transaction.replace(readModel)
        ,
        undone("while it builds", { case _: Defect.Unfoldable => () }): (factory, building) =>
          building *> Store[Task](Next.unbuildable, factory).use_,
        undone("if it is cancelled while it builds", { case `broken` => () }): (factory, building) =>
          for
            began <- Promise.make[Nothing, Unit]
            stuck <- interleaved(factory)(written = building *> began.succeed(()) *> ZIO.never)
            _ <- Store[Task](Next.model, stuck).use_.raceFirst(began.await *> ZIO.fail(broken))
          yield ()
      ),
      on("a node that died while it built leaves versions behind, which the next start drops, whatever they are"):
        factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            _ <- Store[Task](Next.model, dying(factory)).use_.exit
            left <- versions(factory)
            count <- Store[Task](Next.revised, factory).use(_.get(Next.Raised, "emma"))
            versions <- versions(factory)
          yield assertTrue(
            left == Set(
              Popularity.id -> true,
              Guestbook.id -> true,
              Next.Popularity.id -> false,
              Next.Guestbook.id -> false
            ),
            count == 11,
            versions == Set(Next.Popularity.id -> true, Guestbook.id -> true)
          )
      ,
      on("another node of the running version opens at once while the next one builds, and touches nothing"): factory =>
        val forbidden = ZIO.fail(IllegalStateException("A node that shares a store built or registered something"))
        val reading = factory.map: backend =>
          new Forwarding(backend):
            override def node(id: UUID, version: Fingerprint): Resource[Task, Backend.Node[Task]] =
              backend
                .node(id, version)
                .map: node =>
                  new Forwarding.Node(node):
                    override val takeBuild: Task[Backend.Builder] = forbidden
                    override def awaitBuild(accepted: Backend.Builder => Boolean): Task[Backend.Builder] = forbidden
            override def appending[A](body: Backend.Appending[Task] => Task[A]) = forbidden
            override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) = forbidden
            override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
              backend.transaction: transaction =>
                body:
                  new Forwarding.Transaction(transaction):
                    override def register(readModel: Backend.ReadModel) = forbidden
                    override def index(readModel: Backend.ReadModel) = forbidden
                    override def discard(id: ReadModel.Id) = forbidden
                    override def move(readModel: Backend.ReadModel, from: Position, to: Position) = forbidden
                    override def record(taggings: Map[String, io.taig.grimm.store.Tagging]) = forbidden
        for
          (record, recorded) <- Conformance.recording
          counts <- Ref.make(List.empty[Int])
          sharing = Store[Task](model, reading, signals = record)
            .use(_.get(Popularity, "emma"))
            .flatMap(count => counts.update(_ :+ count))
          building <- interleaved(factory)(written = sharing)
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed) *> sharing)
          _ <- Store[Task](Next.model, building).use_
          counts <- counts.get
          reported <- recorded
        yield assertTrue(counts == List(1, 1), reported.isEmpty)
      ,
      on("nodes of the next version that start at once build each of its read models once, and share the store"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            others <- Ref.make(List.empty[Fiber[Throwable, Int]])
            waiting <- Promise.make[Nothing, Unit]
            counted = (backend: Backend.Factory[Task]) =>
              Store[Task](Next.model, backend, signals = record).use: next =>
                next.seed("ada")(borrowed) *> next.get(Next.Popularity, "emma")
            asking = withNodes(factory): node =>
              new Forwarding.Node(node):
                override def awaitBuild(accepted: Backend.Builder => Boolean): Task[Backend.Builder] =
                  waiting.succeed(()) *> node.awaitBuild(accepted)
            joining = ZIO.foreach(List(asking, asking))(counted(_).forkDaemon).flatMap(others.set) *> waiting.await
            building <- interleaved(factory)(written = joining)
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            first <- counted(building)
            counts <- others.get.flatMap(ZIO.foreach(_)(_.join))
            tenure <- tenure(factory)
            reported <- recorded
            built = reported.collect { case Signal.Startup.Built(readModel) => readModel }
            progress = reported.collect { case Signal.Startup.BuildProgress(readModel, _, _) => readModel }
          yield assertTrue(
            built.sortBy(_.name) == List(Next.Popularity.id, Next.Guestbook.id),
            progress.sortBy(_.name) == List(Next.Popularity.id, Next.Guestbook.id),
            tenure.map(_.number) == Some(TenureNumber(2)),
            (first :: counts).max == 4
          )
      ,
      on("one node at a time builds, another one that waits for it can give up, and each knows whose node it is"):
        factory =>
          import Backend.Builder.*
          (node(factory, "next"), node(factory, "next"), node(factory, "later")).tupled.use: (first, second, other) =>
            for
              taken <- ZIO.foreach(List(first, second, other, first))(_.takeBuild)
              waiting = second.awaitBuild(_ == Self)
              givenUp <- waiting.timeout(zio.Duration.fromMillis(300))
              waiting <- waiting.fork
              _ <- ZIO.sleep(zio.Duration.fromMillis(300))
              running <- waiting.poll.map(_.isEmpty)
              accepted <- second.awaitBuild(_ != Other)
              _ <- first.endBuild *> waiting.join
              ended <- ZIO.foreach(List(first, second, other))(_.takeBuild)
              _ <- second.endBuild *> second.endBuild
              released <- node(factory, "later").use(_.takeBuild)
              again <- ZIO.foreach(List(first, other))(_.takeBuild)
            yield assertTrue(
              taken == List(Self, Sibling, Other, Self),
              givenUp.isEmpty,
              running,
              accepted == Sibling,
              ended == List(Sibling, Self, Other),
              released == Self,
              again == List(Self, Other)
            )
      ,
      on("someone erased before, during or after the build is unreadable once the erasure runner is at the head"):
        factory =>
          val members = List("ada", "grace", "mary")
          Store[Task](model, factory).use: store =>
            def erase(member: String) = store.seed("ada")(forgotten(Forgotten(member))) *> store.settle
            for
              _ <- store.seed("ada")(members.map(borrowedBy)*)
              _ <- store.settle
              // Appended before the build, and handled during it
              _ <- store.seed("ada")(forgotten(Forgotten("ada")))
              building <- interleaved(factory)(written = store.settle *> erase("grace"), built = erase("mary"))
              (readable, erased) <- Store[Task](Next.model, building, impatient).use: next =>
                val notes = members.traverse(next.get(Next.Guestbook, _))
                notes <* next.settle <*> notes
            yield assertTrue(readable == members.map(note), erased == members.map(shredded))
      ,
      on("the erasure runner repeats nothing it erased before the build, whether a read model is kept or built"):
        factory =>
          /** Up to where `store` erased whoever its erasure events name. */
          def erased(store: Store[Task, ?]) =
            store.status.map(_.runners.collectFirst { case Status.Runner(_: RunnerId.Erasure, checkpoint, _, _, _) =>
              checkpoint
            })
          for
            before <- Store[Task](model, factory).use: store =>
              store.seed("ada")(borrowed, forgotten(Forgotten("ada"))) *> store.settle *> erased(store)
            kept <- Store[Task](Prompt.model, factory).use(erased)
            built <- Store[Task](Next.model, factory).use(erased)
          yield assertTrue(before.exists(_ >= Position(2)), kept == before, built == before)
      ,
      on("a read model that the version in between didn't declare holds what it missed, and nobody it had erased"):
        factory =>
          for
            _ <- Store[Task](model, factory).use(store => store.seed("ada")(borrowed) *> store.settle)
            _ <- Store[Task](Changed.readModels, factory).use: store =>
              store.seed("ada")(forgotten(Forgotten("ada")), borrowedBy("grace")) *> store.settle
            (missed, erased) <- Store[Task](model, factory).use: store =>
              store.get(Guestbook, "grace") <* store.settle <*> store.get(Guestbook, "ada")
          yield assertTrue(missed == note("grace"), erased == shredded("ada"))
      ,
      on("an automation that both versions declare handles every event once"): factory =>
        Store[Task](model, factory).use: store =>
          val lending = store.seed("ada")(borrowed)
          for
            _ <- lending *> lending *> store.settle *> lending
            building <- interleaved(factory)(written = lending *> store.settle *> lending, built = lending)
            _ <- Store[Task](Next.model, building, impatient).use(next =>
              next.settle *> next.seed("ada")(borrowed) *> next.settle
            )
            thanks <- factory.backend.use: backend =>
              backend.head.flatMap(backend.read(query(item("Thanked")()), Position.start, _).compile.count)
          yield assertTrue(thanks == 7L)
      ,
      on("an imported history is built by the first version, and by the next one beside it"): factory =>
        for
          _ <- importing(factory)
          counts <- Store[Task](model, factory).use: store =>
            for
              first <- store.get(Popularity, "emma")
              building <- interleaved(factory)(written = store.seed("ada")(borrowed))
              second <- Store[Task](Next.model, building, impatient).use(_.get(Next.Popularity, "emma"))
            yield (first, second)
        yield assertTrue(counts == (3, 4)),
      on("a history can still be imported after the first node of a new store died while it built"): factory =>
        for
          _ <- Store[Task](model, dying(factory)).use_.exit
          left <- versions(factory)
          _ <- importing(factory)
          count <- Store[Task](model, factory).use(_.get(Popularity, "emma"))
        yield assertTrue(left == Set(Popularity.id -> false, Guestbook.id -> false), count == 3),
      on("a start is refused if yet another version took the store over while it built, and leaves nothing behind"):
        factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            building <- interleaved(unguarded(factory))(built = Store[Task](later, unguarded(factory)).use_)
            refused <- Store[Task](Next.model, building).use_.exit
            versions <- versions(factory)
            tenure <- tenure(factory)
            again <- Store[Task](Next.model, factory).use(_.get(Next.Popularity, "emma"))
          yield assertTrue(
            refused == Exit.fail(Defect.Overtaken(by = TenureNumber(2))),
            versions == Set(Popularity.id -> true, Guestbook.id -> true),
            tenure.map(_.number) == Some(TenureNumber(2)),
            again == 1
          )
      ,
      on("a start whose own version took the store over while it built joins it"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          building <- interleaved(unguarded(factory))(built = Store[Task](Next.model, unguarded(factory)).use_)
          count <- Store[Task](Next.model, building).use: next =>
            next.seed("ada")(borrowed) *> next.get(Next.Popularity, "emma")
          tenure <- tenure(factory)
        yield assertTrue(count == 2, tenure.map(_.number) == Some(TenureNumber(2))),
      on("an asynchronous read model that lags holds every event at once if the next version keeps it inline"):
        factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            notes <- Store[Task](Prompt.model, factory).use: next =>
              next.get(Prompt.Guestbook, "ada") <* next.seed("ada")(borrowedBy("grace")) <*>
                next.get(Prompt.Guestbook, "grace")
          yield assertTrue(notes == (note("ada"), note("grace")))
    ) @@ TestAspect.withLiveClock
