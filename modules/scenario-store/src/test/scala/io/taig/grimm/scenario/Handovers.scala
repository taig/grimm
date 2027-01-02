package io.taig.grimm.scenario

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Inline
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import io.taig.otter.component.JsonComponent.*
import zio.Clock
import zio.Exit
import zio.Fiber
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestClock
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.live
import zio.test.suite
import zio.test.test

import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about opening a store in two steps: a new application version is prepared beside
  * the one that holds the store, and once it is opened, it waits for that one to let go before it takes the store over
  * (ADR 0058). All of it runs on the test clock, which stands still unless a test moves it, so nothing here waits for a
  * handover's limit unless a test lets it pass.
  */
object Handovers:
  import Deploys.Next
  import Deploys.note
  import Deploys.versions
  import Takeovers.*

  /** A store that a test closes when it wants to. */
  final case class Open[+A](store: A, close: Task[Unit])

  /** `resource`, which stays in use until it is closed. */
  def opened[A](resource: Resource[Task, A]): Task[Open[A]] =
    resource.allocated.flatMap: (store, close) =>
      Ref.make(close).map(close => Open(store, close.getAndSet(ZIO.unit).flatten))

  /** Long enough, by the clock on the wall, for what doesn't wait to be done. */
  val meanwhile: Task[Unit] = live(ZIO.sleep(zio.Duration.fromMillis(400)))

  /** How long a test may take, by the clock on the wall, before it fails: what it waits for may never happen. */
  val limit: zio.Duration = zio.Duration.fromSeconds(60)

  /** Waits until `condition` holds, by the clock on the wall. */
  def eventually(condition: Task[Boolean]): Task[Unit] =
    condition
      .flatMap(holds => (live(ZIO.sleep(zio.Duration.fromMillis(10))) *> eventually(condition)).unless(holds))
      .unit

  /** Whether `fiber` still runs, after it had the time to end. */
  def pending(fiber: Fiber[Any, Any]): Task[Boolean] = meanwhile *> fiber.poll.map(_.isEmpty)

  /** The version after the next one, which has yet another version of how often a book was lent. */
  object Third:
    val Popularity = readModel(Lendings, int, version = 3, Inline)

    val model = EventModel("Library")(events, EmptyTuple, (lend, thank), (Popularity, Next.Guestbook), thankBorrowers)

  /** `factory`, whose last node loses the right to build once `lose` runs, as if its connection was gone. */
  final case class Losing(factory: Backend.Factory[Task], lose: Task[Unit])

  def losing(factory: Backend.Factory[Task]): Task[Losing] =
    Ref
      .make[Task[Unit]](ZIO.unit)
      .map: lose =>
        val capturing = factory.map: backend =>
          new Forwarding(backend):
            override def node(id: UUID, version: Fingerprint): Resource[Task, Backend.Node[Task]] =
              backend.node(id, version).evalTap(node => lose.set(node.endBuild))
        Losing(capturing, lose.get.flatten)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** Whether `signal` is about waiting for the running version, or about taking the store over from it. */
    def isHandover(signal: Signal): Boolean = signal match
      case _: (Signal.Startup.Waiting | Signal.Startup.TakenOver) => true
      case _                                                      => false

    def isWaiting(signal: Signal): Boolean = signal match
      case _: Signal.Startup.Waiting => true
      case _                         => false

    /** The next version's read models, each current or not. */
    def replacing(current: Boolean): Set[(ReadModel.Id, Boolean)] =
      Set(Next.Popularity.id -> current, Next.Guestbook.id -> current)

    /** Whether both read models of the next version are at the head of the database `factory` opens. */
    def caughtUp(factory: Backend.Factory[Task]): Task[Boolean] =
      factory.backend
        .use(backend => backend.head <*> backend.registry)
        .map: (head, registry) =>
          replacing(current = false).forall: (id, _) =>
            registry.get(RunnerId.ReadModel(id)).exists(_.checkpoint >= head)

    /** `factory`, whose takeovers tell `moved` of every read model that they fold events into. */
    def folding(factory: Backend.Factory[Task], moved: Ref[List[ReadModel.Id]]): Backend.Factory[Task] =
      Deploys.takingOver(factory): transaction =>
        new Forwarding.TakingOver(transaction):
          override def move(readModel: Backend.ReadModel, from: Position, to: Position) =
            moved.update(_ :+ readModel.id) *> transaction.move(readModel, from, to)

    /** Which read models `signals` say were being built, once per batch. */
    def progress(signals: List[Signal]): List[ReadModel.Id] = signals.collect:
      case Signal.Startup.BuildProgress(readModel, _, _) => readModel

    suite("Handovers")(
      on("the running version reads and writes beside a prepared one, which has every change once it is open"):
        factory =>
          Store[Task](model, factory).use: store =>
            /** Lends the book once more, and says how often it was lent then. */
            val lending = store.execute(lend)(loan, "ada").accepted *> store.get(Popularity, "emma")
            for
              first <- lending
              (second, read) <- Store
                .prepare[Task](Next.model, factory, impatient)
                .use: prepared =>
                  for
                    second <- lending
                    next <- prepared.open
                    read <- next.get(Next.Popularity, "emma") <*> next.get(Next.Guestbook, "ada")
                  yield (second, read)
              refused <- lending.exit
            yield assertTrue(
              List(first, second) == List(1, 2),
              read == (2, note("ada")),
              refused == Exit.fail(Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(2)))
            )
      ,
      on("a store opens as soon as every store of the running version is closed"): factory =>
        for
          (record, recorded) <- Conformance.recording
          first <- opened(Store[Task](model, factory))
          second <- opened(Store[Task](model, factory))
          count <- Store
            .prepare[Task](Next.model, factory, signals = record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(_.exists(isWaiting)))
                _ <- first.close
                waiting <- pending(opening)
                _ <- second.store.seed("ada")(borrowed) *> second.close
                next <- opening.join
                count <- next.get(Next.Popularity, "emma")
              yield (waiting, count)
          reported <- recorded
        yield assertTrue(
          count == (true, 1),
          reported.filter(isHandover) == List(
            Signal.Startup.Waiting(tenure = TenureNumber(1), limit = 1.minute),
            Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true)
          )
        ),
      on("a store takes over once the limit has passed if the running version never closes, which is refused then"):
        factory =>
          Store[Task](model, factory).use: store =>
            for
              (record, recorded) <- Conformance.recording
              start <- Clock.instant
              // It looks for what was appended as rarely as it waits, or every step of the clock had it look many times
              settings = Store.Settings(handover = 1.minute, poll = 1.minute)
              (waiting, count, refused) <- Store
                .prepare[Task](Next.model, factory, settings, record)
                .use: prepared =>
                  for
                    opening <- prepared.open.fork
                    _ <- eventually(TestClock.sleeps.map(_.contains(start.plusSeconds(60))))
                    _ <- TestClock.adjust(zio.Duration.fromSeconds(59))
                    waiting <- pending(opening)
                    _ <- store.seed("ada")(borrowed)
                    _ <- TestClock.adjust(zio.Duration.fromSeconds(1))
                    next <- opening.join
                    refused <- store.seed("ada")(borrowed).exit
                    count <- next.get(Next.Popularity, "emma")
                  yield (waiting, count, refused)
              reported <- recorded
            yield assertTrue(
              waiting,
              count == 1,
              refused == Exit.fail(Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(2))),
              reported.filter(isHandover) == List(
                Signal.Startup.Waiting(tenure = TenureNumber(1), limit = 1.minute),
                Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = false)
              )
            )
      ,
      on("what the running version appends while a store waits is folded before the takeover, not in it"): factory =>
        for
          moved <- Ref.make(List.empty[ReadModel.Id])
          (record, recorded) <- Conformance.recording
          running <- opened(Store[Task](model, factory))
          settings = Store.Settings(handover = 1.hour)
          count <- Store
            .prepare[Task](Next.model, folding(factory, moved), settings, record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(_.exists(isWaiting)))
                _ <- running.store.seed("ada")(borrowed, borrowed, borrowed)
                _ <- eventually(TestClock.adjust(zio.Duration.fromScala(settings.poll)) *> caughtUp(factory))
                _ <- running.close
                next <- opening.join
                count <- next.get(Next.Popularity, "emma")
              yield count
          moved <- moved.get
        yield assertTrue(count == 3, moved.isEmpty),
      on("what was appended since a store was prepared is folded before the takeover, but for a batch"): factory =>
        for
          moved <- Ref.make(List.empty[ReadModel.Id])
          running <- opened(Store[Task](model, factory))
          count <- Store
            .prepare[Task](Next.model, folding(factory, moved), Store.Settings(batch = 1))
            .use: prepared =>
              running.store.seed("ada")(borrowed, borrowed, borrowed) *> running.close *>
                prepared.open.flatMap(_.get(Next.Popularity, "emma"))
          moved <- moved.get
        yield assertTrue(count == 3, moved.distinct == moved),
      on("an asynchronous read model that lags is folded before the takeover, if every append is to fold into it then"):
        factory =>
          for
            moved <- Ref.make(List.empty[ReadModel.Id])
            running <- opened(Store[Task](model, factory))
            _ <- running.store.seed("ada")(borrowed, borrowed, borrowed)
            read <- Store
              .prepare[Task](Deploys.Prompt.model, folding(factory, moved), Store.Settings(batch = 1))
              .use(prepared => running.close *> prepared.open.flatMap(_.get(Deploys.Prompt.Guestbook, "ada")))
            moved <- moved.get
          yield assertTrue(read == note("ada"), moved.isEmpty)
      ,
      on("a second node is prepared while the first one still builds, and opens after it without building anything"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            running <- opened(Store[Task](model, factory))
            _ <- running.store.seed("ada")(borrowed)
            began <- Promise.make[Nothing, Unit]
            finish <- Promise.make[Nothing, Unit]
            building <- Deploys.interleaved(factory)(written = began.succeed(()) *> finish.await)
            preparing <- opened(Store.prepare[Task](Next.model, building)).fork
            _ <- began.await
            second <- opened(Store.prepare[Task](Next.model, factory, signals = record))
            building <- preparing.poll.map(_.isEmpty)
            joining <- second.store.open.fork
            waitsForBuild <- pending(joining)
            _ <- finish.succeed(())
            first <- preparing.join
            _ <- running.close
            waitsForTakeover <- pending(joining)
            next <- first.store.open
            joined <- joining.join
            _ <- next.seed("ada")(borrowed)
            count <- joined.get(Next.Popularity, "emma")
            tenure <- tenure(factory)
            _ <- first.close
            _ <- joined.seed("ada")(borrowed) *> second.close
            reported <- recorded
          yield assertTrue(
            building,
            waitsForBuild,
            waitsForTakeover,
            count == 2,
            tenure.map(_.number) == Some(TenureNumber(2)),
            reported.isEmpty
          )
      ,
      on("if the node that builds dies, another one that waits for it builds everything anew and takes over"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            running <- opened(Store[Task](model, factory))
            _ <- running.store.seed("ada")(borrowed)
            began <- Promise.make[Nothing, Unit]
            stuck <- Deploys.interleaved(Deploys.dying(factory))(written = began.succeed(()) *> ZIO.never)
            building <- Store.prepare[Task](Next.model, stuck).use_.fork
            _ <- began.await
            count <- Store
              .prepare[Task](Next.model, factory, signals = record)
              .use: prepared =>
                for
                  opening <- prepared.open.fork
                  waiting <- pending(opening)
                  _ <- building.interrupt
                  _ <- eventually(recorded.map(_.exists(isWaiting)))
                  _ <- running.store.seed("ada")(borrowed) *> running.close
                  next <- opening.join
                  count <- next.get(Next.Popularity, "emma")
                yield (waiting, count)
            versions <- versions(factory)
            reported <- recorded
          yield assertTrue(
            count == (true, 2),
            versions == replacing(current = true),
            progress(reported).toSet == Set(Next.Popularity.id, Next.Guestbook.id)
          )
      ,
      on("if the node that built is released without having been opened, another one builds and takes over"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          first <- opened(Store.prepare[Task](Next.model, factory))
          (waiting, count) <- Store
            .prepare[Task](Next.model, factory)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                waiting <- pending(opening)
                _ <- first.close
                next <- opening.join
                count <- next.get(Next.Popularity, "emma")
              yield (waiting, count)
        yield assertTrue(waiting, count == 1),
      on("a node isn't prepared while one of yet another version builds, and builds beside that one once it took over"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            running <- opened(Store[Task](model, factory))
            _ <- running.store.seed("ada")(borrowed)
            next <- opened(Store.prepare[Task](Next.model, factory))
            preparing <- opened(Store.prepare[Task](Third.model, factory, signals = record)).fork
            _ <- eventually(recorded.map(_.contains(Signal.Startup.Blocked)))
            waiting <- pending(preparing)
            before <- recorded
            _ <- running.close
            store <- next.store.open
            third <- preparing.join
            built <- versions(factory)
            _ <- store.seed("ada")(borrowed) *> next.close
            count <- third.store.open.flatMap(_.get(Third.Popularity, "emma"))
            tenure <- tenure(factory)
            _ <- third.close
            reported <- recorded
          yield assertTrue(
            waiting,
            before == List(Signal.Startup.Blocked),
            built == replacing(current = true) + (Third.Popularity.id -> false),
            count == 2,
            tenure.map(_.number) == Some(TenureNumber(3)),
            progress(reported) == List(Third.Popularity.id),
            reported.count(_ == Signal.Startup.Blocked) == 1
          )
      ,
      on("a node that waits for one of another version to build builds once that one is given up, or is cancelled"):
        factory =>
          Store[Task](model, factory).use: store =>
            for
              _ <- store.seed("ada")(borrowed)
              next <- opened(Store.prepare[Task](Next.model, factory))
              cancelled <- opened(Store.prepare[Task](Third.model, factory)).fork
              preparing <- opened(Store.prepare[Task](Third.model, factory)).fork
              waiting <- pending(preparing)
              _ <- cancelled.interrupt
              _ <- next.close
              third <- preparing.join
              built <- versions(factory)
              _ <- third.close
            yield assertTrue(
              waiting,
              built == Set(
                Popularity.id -> true,
                Guestbook.id -> true,
                Third.Popularity.id -> false,
                Next.Guestbook.id -> false
              )
            )
      ,
      suite("A node that built and then lost the right to build")(
        on("gets it again, and builds nothing twice"): factory =>
          for
            (record, recorded) <- Conformance.recording
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            losing <- losing(factory)
            count <- Store
              .prepare[Task](Next.model, losing.factory, signals = record)
              .use(prepared => losing.lose *> prepared.open.flatMap(_.get(Next.Popularity, "emma")))
            reported <- recorded
          yield assertTrue(
            count == 1,
            progress(reported).sortBy(_.name) == List(Next.Popularity.id, Next.Guestbook.id)
          ),
        on("builds anew if another one dropped what it built"): factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            losing <- losing(factory)
            count <- Store
              .prepare[Task](Next.model, losing.factory)
              .use: prepared =>
                losing.lose *> Store.prepare[Task](Next.model, factory).use_ *>
                  prepared.open.flatMap(_.get(Next.Popularity, "emma"))
          yield assertTrue(count == 1),
        on("finishes what another one left half built"): factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed, borrowed))
            losing <- losing(factory)
            // It built how often a book was lent already, and dies in the middle of the guestbook
            dying <- Deploys.interleaved(Deploys.keeping(factory))(written = ZIO.fail(Deploys.broken))
            (failed, count) <- Store
              .prepare[Task](Next.model, losing.factory)
              .use: prepared =>
                losing.lose *>
                  (Store.prepare[Task](Next.model, dying, Store.Settings(batch = 1)).use_.exit <*>
                    prepared.open
                      .flatMap(next => next.get(Next.Popularity, "emma") <*> next.get(Next.Guestbook, "ada")))
          yield assertTrue(failed == Exit.fail(Deploys.broken), count == (2, note("ada"))),
        on("waits for another one that has it by then, and joins that one"): factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
            losing <- losing(factory)
            (waiting, count) <- Store
              .prepare[Task](Next.model, losing.factory)
              .use: first =>
                for
                  _ <- losing.lose
                  second <- opened(Store.prepare[Task](Next.model, factory))
                  opening <- first.open.fork
                  waiting <- pending(opening)
                  next <- second.store.open
                  joined <- opening.join
                  _ <- next.seed("ada")(borrowed)
                  count <- joined.get(Next.Popularity, "emma")
                  _ <- second.close
                yield (waiting, count)
            tenure <- tenure(factory)
          yield assertTrue(waiting, count == 2, tenure.map(_.number) == Some(TenureNumber(2)))
      ),
      on("a node that still builds while another one of its version takes the store over joins that one"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          // As if it lost the right to build once it had built everything, which the other node gets then
          first <- opened(Store.prepare[Task](Next.model, Deploys.unguarded(factory)))
          began <- Promise.make[Nothing, Unit]
          finish <- Promise.make[Nothing, Unit]
          building <- Deploys.interleaved(Deploys.unguarded(factory))(written = began.succeed(()) *> finish.await)
          preparing <- opened(Store.prepare[Task](Next.model, building)).fork
          _ <- began.await
          next <- first.store.open
          _ <- finish.succeed(())
          second <- preparing.join
          joined <- second.store.open
          _ <- next.seed("ada")(borrowed)
          count <- joined.get(Next.Popularity, "emma")
          _ <- second.close *> first.close
          tenure <- tenure(factory)
        yield assertTrue(count == 2, tenure.map(_.number) == Some(TenureNumber(2))),
      on("a prepared store that is released without having been opened leaves everything as it was"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed("ada")(borrowed) *> store.settle
            before <- contents(factory)
            built <- Store.prepare[Task](Next.model, factory).surround(versions(factory))
            after <- contents(factory)
            _ <- store.seed("ada")(borrowed) *> store.settle
            count <- store.get(Popularity, "emma")
          yield assertTrue(
            built == replacing(current = false) ++ Set(Popularity.id -> true, Guestbook.id -> true),
            after == before,
            count == 2
          ),
      on("a node of the running version opens at once while the next one waits, and is waited for as well"): factory =>
        for
          (record, recorded) <- Conformance.recording
          (recordAnother, recordedAnother) <- Conformance.recording
          running <- opened(Store[Task](model, factory))
          _ <- running.store.seed("ada")(borrowed)
          (count, waiting) <- Store
            .prepare[Task](Next.model, factory, signals = record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(_.exists(isWaiting)))
                another <- opened(Store[Task](model, factory, signals = recordAnother))
                _ <- running.close
                waiting <- pending(opening)
                count <- another.store.get(Popularity, "emma")
                _ <- another.close *> opening.join
              yield (count, waiting)
          reported <- recordedAnother
        yield assertTrue(count == 1, waiting, reported.isEmpty),
      on("a node of the new version opens at once although the version before never closed its store"): factory =>
        Store[Task](model, factory).surround:
          for
            (record, recorded) <- Conformance.recording
            count <- Store[Task](Next.model, factory, impatient).use: first =>
              Store
                .prepare[Task](Next.model, factory, signals = record)
                .evalMap(_.open)
                .use(second => first.seed("ada")(borrowed) *> second.get(Next.Popularity, "emma"))
            reported <- recorded
          yield assertTrue(count == 1, reported.isEmpty)
      ,
      on("a store that was replaced before and never closed isn't waited for by the takeover after that"): factory =>
        Store[Task](model, factory).surround:
          for
            (record, recorded) <- Conformance.recording
            _ <- Store[Task](Next.model, factory, impatient).use_
            _ <- Store[Task](later, factory, signals = record).use_
            reported <- recorded
          yield assertTrue(
            reported.filter(isHandover) == List(Signal.Startup.TakenOver(tenure = TenureNumber(3), vacated = true))
          )
      ,
      on("a takeover that failed can be tried again, which builds nothing twice"): factory =>
        for
          (record, recorded) <- Conformance.recording
          fails <- Ref.make(true)
          failing = Deploys.takingOver(factory): transaction =>
            new Forwarding.TakingOver(transaction):
              override def begin(version: Fingerprint) =
                transaction.begin(version) <* ZIO.whenZIO(fails.getAndSet(false))(ZIO.fail(Deploys.broken))
          (failed, appended, count) <- Store[Task](model, factory).use: store =>
            store.seed("ada")(borrowed) *> Store
              .prepare[Task](Next.model, failing, impatient, record)
              .use: prepared =>
                for
                  failed <- prepared.open.exit
                  appended <- store.seed("ada")(borrowed).exit
                  next <- prepared.open
                  again <- prepared.open
                  _ <- again.seed("ada")(borrowed)
                  count <- next.get(Next.Popularity, "emma")
                yield (failed, appended, count)
          reported <- recorded
        yield assertTrue(
          failed == Exit.fail(Deploys.broken),
          appended.isSuccess,
          count == 3,
          progress(reported).sortBy(_.name) == List(Next.Popularity.id, Next.Guestbook.id)
        ),
      on("a store that gave up waiting leaves the running version as it was, and can be opened later"): factory =>
        for
          (record, recorded) <- Conformance.recording
          running <- opened(Store[Task](model, factory))
          (appended, count) <- Store
            .prepare[Task](Next.model, factory, signals = record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(_.exists(isWaiting)))
                _ <- opening.interrupt
                appended <- running.store.seed("ada")(borrowed).exit
                _ <- running.close
                count <- prepared.open.flatMap(_.get(Next.Popularity, "emma"))
              yield (appended, count)
        yield assertTrue(appended.isSuccess, count == 1),
      on(
        "a store whose opening is cancelled once it took over still occupies its tenure and gives up the right to build"
      ): factory =>
        for
          taken <- Promise.make[Nothing, Unit]
          finish <- Promise.make[Nothing, Unit]
          slow = Deploys.withNodes(factory): node =>
            new Forwarding.Node(node):
              override def occupy(tenure: TenureNumber): Task[Unit] =
                taken.succeed(()) *> finish.await *> node.occupy(tenure)
          _ <- Store[Task](model, factory).use_
          (occupied, builder) <- Store
            .prepare[Task](Next.model, slow)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- taken.await
                cancelling <- opening.interrupt.fork
                _ <- meanwhile *> finish.succeed(()) *> cancelling.join
                _ <- prepared.open
                occupied <- factory.backend.use(_.occupied(TenureNumber(2)))
                builder <- Deploys.node(factory, "next").use(_.takeBuild)
              yield (occupied, builder)
        yield assertTrue(occupied, builder == Backend.Builder.Self),
      on("a prepared store doesn't take over from a version that took the store over since it was prepared"): factory =>
        val overtaking = Store[Task](later, Deploys.unguarded(factory)).use_
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          refused <- (Store.prepare[Task](Next.model, factory), Store.prepare[Task](model, factory)).tupled.use:
            (next, running) => overtaking *> (next.open.exit <*> running.open.exit)
          versions <- versions(factory)
          tenure <- tenure(factory)
        yield assertTrue(
          refused == (
            Exit.fail(Defect.Overtaken(by = TenureNumber(2))),
            Exit.fail(Defect.Overtaken(by = TenureNumber(2)))
          ),
          versions == Set(Popularity.id -> true, Guestbook.id -> true),
          tenure.map(_.number) == Some(TenureNumber(2))
        )
      ,
      on("a store that closes occupies its tenure until its runners have stopped"): factory =>
        for
          entered <- Promise.make[Nothing, Unit]
          finish <- Promise.make[Nothing, Unit]
          (record, recorded) <- Conformance.recording
          // What a runner is in the middle of when its store closes
          slow = Deploys.withNodes(factory): node =>
            new Forwarding.Node(node):
              override def runnerLock(tenure: TenureNumber) =
                node.runnerLock(tenure) <* Resource.onFinalize(entered.succeed(()) *> finish.await)
          running <- opened(Store[Task](model, slow, signals = record).flatTap(_.runners))
          _ <- eventually(recorded.map(RunnerLocks.taken(_).nonEmpty))
          occupied = factory.backend.use(_.occupied(TenureNumber(1)))
          before <- occupied
          closing <- running.close.fork
          _ <- entered.await *> meanwhile
          stopping <- occupied
          _ <- finish.succeed(()) *> closing.join
          after <- occupied
        yield assertTrue(before, stopping, !after)
    ) @@ TestAspect.timeout(limit)
