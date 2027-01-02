package io.taig.grimm.store.memory

import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Noticing
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.scenario.Conformance
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Counting
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Deploys
import io.taig.grimm.scenario.Erased
import io.taig.grimm.scenario.Erasing
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Fragility
import io.taig.grimm.scenario.GivingUp
import io.taig.grimm.scenario.Handovers
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.NoticingScenarios
import io.taig.grimm.scenario.Outage
import io.taig.grimm.scenario.Ports
import io.taig.grimm.scenario.RunnerLocks
import io.taig.grimm.scenario.WorkingOff
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.ErasureRunner
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import io.taig.grimm.store.Timeout
import zio.Clock
import zio.Promise
import zio.Ref
import zio.Task
import zio.UIO
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*

/** When a store's runners run, on the in-memory store under the test clock and with the default settings: when a
  * standby asks for the runner lock and what a node does that lost it, polling, backing off, waits and their timeouts,
  * and the signals and status that report them. Only the in-memory store keeps a test clock deterministic, as nothing
  * in it waits for I/O that a test clock would move on without (ADR 0030).
  */
object RunnerTimingTest extends ZIOSpecDefault:
  /** The settings every store here runs with: the defaults, as production runs them. */
  val settings: Store.Settings = Store.Settings.default

  /** Advances the test clock by `duration`. */
  def advance(duration: FiniteDuration): UIO[Unit] =
    // Qualified, as `scala.concurrent.duration.Duration` is imported
    TestClock.adjust(zio.Duration.fromScala(duration))

  /** Waits until whatever goes on waits for the clock, or for something to happen. The clock stands still. */
  val settled: UIO[Unit] = advance(Duration.Zero)

  /** How long it is since `started`. */
  def since(started: Instant): UIO[FiniteDuration] =
    Clock.instant.map(at => java.time.Duration.between(started, at).toNanos.nanos)

  /** `factory`, and how often a store that it opens asked its backend for anything. */
  def counted(factory: Backend.Factory[Task]): UIO[(Backend.Factory[Task], UIO[Int])] =
    Ref.make(0).map(asked => (factory.map(Counting(_, asked.update(_ + 1))), asked.get))

  /** Whether `condition` came to hold within `span`, looking before each step as the test clock advances by the poll
    * interval.
    */
  def within(span: FiniteDuration)(condition: Task[Boolean]): Task[Boolean] =
    def polling(waited: FiniteDuration): Task[Boolean] =
      condition.flatMap: met =>
        if met || waited >= span then ZIO.succeed(met)
        else advance(settings.poll) *> polling(waited + settings.poll)
    polling(Duration.Zero)

  /** Advances the test clock by the poll interval until `condition` holds, or fails naming `what` never happened. It
    * gives up one poll interval after the wait timeout has passed, so a fiber that an await's timeout woke always gets
    * a step to finish in.
    */
  def until(what: String)(condition: Task[Boolean]): Task[Unit] =
    within(settings.timeout + settings.poll)(condition).flatMap: met =>
      ZIO.fail(IllegalStateException(s"$what never happened within ${settings.timeout}")).unless(met).unit

  /** What `task` ends with, advancing the test clock by the poll interval until it ends, or failing naming `what` never
    * happened, as [[until]] does.
    */
  def waiting[A](what: String)(task: Task[A]): Task[A] =
    task.fork.flatMap: fiber =>
      until(what)(fiber.poll.map(_.isDefined)).onError(_ => fiber.interrupt) *> fiber.join

  /** A store that doesn't answer for a while, whose caller can't take back what it asked: as a statement that was sent
    * to a database can't be canceled before it is answered.
    */
  final class Silence(silent: Ref[Boolean], answer: Promise[Nothing, Unit]):
    val begin: UIO[Unit] = silent.set(true)

    /** Answers whatever is asked from here on, but nothing that was asked before. */
    val pass: UIO[Unit] = silent.set(false)

    /** Answers everything. */
    val end: UIO[Unit] = pass *> answer.succeed(()).unit

    /** Ends once it is answered. */
    val ask: UIO[Unit] = ZIO.uninterruptible(answer.await).whenZIO(silent.get).unit

    /** `factory`, whose backends can't say what the head is meanwhile, which every runner asks first. */
    def over(factory: Backend.Factory[Task]): Backend.Factory[Task] = factory.map: backend =>
      new Forwarding(backend):
        override val head = ask *> backend.head

  object Silence:
    val make: UIO[Silence] = (Ref.make(false) <*> Promise.make[Nothing, Unit]).map(Silence(_, _))

  /** A database as one node opens it that `records` its signals: when it asked for the runner lock, how many
    * transactions it ran, and the nodes that took the lock.
    */
  final case class Asking(
      factory: Backend.Factory[Task],
      record: Signal => Task[Unit],
      asks: Task[List[Instant]],
      transactions: Task[Int],
      taken: Task[List[UUID]]
  )

  object Asking:
    /** `factory`, counting what the node does that opens it. */
    def counted(factory: Backend.Factory[Task]): Task[Asking] =
      for
        (record, recorded) <- Conformance.recording
        asks <- Ref.make(List.empty[Instant])
        transactions <- Ref.make(0)
        counting = factory.map: backend =>
          new Forwarding(backend):
            override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
              transactions.update(_ + 1) *> backend.transaction(body)
        asking = Deploys.withNodes(counting): node =>
          new Forwarding.Node(node):
            override def runnerLock(tenure: TenureNumber) =
              Resource.eval(Clock.instant.flatMap(at => asks.update(_ :+ at))) *> node.runnerLock(tenure)
      yield Asking(asking, record, asks.get, transactions.get, recorded.map(RunnerLocks.taken))

  val runners: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Deliveries.*

    val move = Move(BookId("1"), front, back)

    suite("Runners")(
      test("a wait on a position the read model handles nothing at ends"):
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            database
              .store(Deliveries.model)
              .use: store =>
                store.runners.surround:
                  for
                    moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                    built <- waiting("The wait on Capacities ending")(store.await(Capacities, moved.position))
                  yield assertTrue(built == Right(()))
      ,
      test("a wait that no runner ends gives up as a timeout once the wait timeout has passed"):
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            database
              .store(Deliveries.model)
              .use: store =>
                for
                  moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                  started <- Clock.instant
                  waited <- waiting("The wait on Mentions giving up")(store.await(Mentions, moved.position))
                  ended <- Clock.instant
                  atFront <- store.get(Mentions, front)
                yield assertTrue(
                  waited == Left(Timeout(settings.timeout)),
                  // Qualified, as `scala.concurrent.duration.Duration` is imported
                  java.time.Duration.between(started, ended).toNanos == settings.timeout.toNanos,
                  atFront == 0
                )
      ,
      test("a failing fold stops its runner alone, which keeps its checkpoint, and resumes once the fold succeeds"):
        val fragility = Fragility()
        import fragility.*
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            (database.store(fragility.model), database.factory.open(Store.readModels(fragility.model))).tupled.use:
              (store, other) =>
                val registration = other.registry.map(_.get(RunnerId.ReadModel(Fragile.id)))
                val failure = registration.map(_.flatMap(_.failure))
                store.runners.surround:
                  for
                    _ <- ZIO.succeed(failing.set(true))
                    moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                    mentioned <- waiting("The wait on Mentions ending")(store.await(Mentions, moved.position))
                    stopped <- waiting("The wait on Fragile giving up")(store.await(Fragile, moved.position))
                    recorded <- failure
                    checkpoint <- registration.map(_.map(_.checkpoint))
                    _ <- ZIO.succeed(failing.set(false))
                    resumed <- waiting("The wait on Fragile ending")(store.await(Fragile, moved.position))
                    cleared <- failure
                    moves <- store.get(Fragile)
                  yield assertTrue(
                    mentioned == Right(()),
                    stopped == Left(Timeout(settings.timeout)),
                    recorded.map(_.exception) == Some(classOf[IllegalStateException].getName),
                    recorded.map(_.position) == Some(moved.position),
                    checkpoint.exists(_.value < moved.position.value),
                    resumed == Right(()),
                    cleared.isEmpty,
                    moves == 1
                  )
      ,
      test("the runner lock passes to a standby node when its holder stops"):
        for
          database <- MemoryDatabase.empty[Task]
          (record, recorded) <- Conformance.recording
          store = database.store(Deliveries.model, signals = record)
          taken = recorded.map(RunnerLocks.taken)
          (before, after, moves) <- (store, store).tupled.use: (holder, standby) =>
            for
              (_, stop) <- holder.runners.allocated
              first <- holder.execute(Inventory.limitedMove)(move, author).accepted
              before <- waiting("The holder catching AllMoves up")(holder.await(AllMoves, first.position))
              after <- standby.runners.surround:
                for
                  _ <- stop
                  _ <- until("The standby taking the runner lock")(taken.map(_.sizeIs == 2))
                  second <- holder.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                  after <- waiting("The standby catching AllMoves up")(standby.await(AllMoves, second.position))
                yield after
              moves <- standby.get(AllMoves)
            yield (before, after, moves)
          nodes <- taken
        yield assertTrue(before == Right(()), after == Right(()), moves == 2, nodes.distinct.size == 2)
      ,
      test("a node that lost the runner lock gives way after three seconds if it isn't answered, and then goes on"):
        for
          database <- MemoryDatabase.empty[Task]
          (record, recorded) <- Conformance.recording
          silence <- Silence.make
          asks <- Ref.make(0)
          lost <- Promise.make[Nothing, Unit]
          losing = Deploys.withNodes(silence.over(database.factory)): node =>
            new Forwarding.Node(node):
              override def runnerLock(tenure: TenureNumber) =
                (Resource.eval(asks.getAndUpdate(_ + 1)), node.runnerLock(tenure)).mapN: (ask, lock) =>
                  if ask == 0 then lock.as(Backend.RunnerLock(lost.await)) else lock
          (factory, hint) <- Deploys.hinting(losing)
          reported = recorded.map(_.collect { case signal: Signal.Runner => signal })
          (before, after, moves, last) <- Store[Task](Deliveries.model, factory, signals = record).use: store =>
            store.runners
              .surround:
                for
                  _ <- settled *> silence.begin *> hint *> settled
                  // Whatever is asked from here on is answered, as over a new connection
                  _ <- silence.pass *> lost.succeed(())
                  before <- settled *> advance(2900.milliseconds) *> reported
                  after <- advance(100.milliseconds) *> settled *> reported
                  _ <- store.execute(Inventory.limitedMove)(move, author).accepted
                  moves <- settled *> store.get(AllMoves)
                  // What was asked before is answered now, and nobody waits for that anymore
                  last <- silence.end *> settled *> Handovers.meanwhile *> (store.get(AllMoves) <*> reported)
                yield (before, after, moves, last)
              .ensuring(silence.end)
        yield (before, after) match
          case (List(taken: Signal.Runner.LockTaken), List(_, gone: Signal.Runner.LockLost, again)) =>
            assertTrue(gone.node == taken.node, again == taken, moves == 1, last == (1, after))
          case other => assertNever(s"Unexpected $other")
      ,
      test("a node does nothing to keep the runner lock, and one that stands by asks for it every few seconds"):
        for
          database <- MemoryDatabase.empty[Task]
          held <- Asking.counted(database.factory)
          stoodBy <- Asking.counted(database.factory)
          (transactions, rested, lock, node) <- (
            Store[Task](Inventory.model, held.factory, signals = held.record),
            Store[Task](Inventory.model, stoodBy.factory, signals = stoodBy.record)
          ).tupled.use: (holder, standby) =>
            holder.runners.surround:
              for
                _ <- until("The holder taking the runner lock")(held.taken.map(_.nonEmpty))
                _ <- waiting("The erasure runner passing")(holder.awaitErasure(Position.start))
                transactions <- held.transactions
                (rested, lock) <- standby.runners.surround:
                  for
                    _ <- within(settings.standby * 10)(ZIO.succeed(false))
                    rested <- held.transactions
                    lock <- standby.status.map(_.runnerLock)
                  yield (rested, lock)
                node <- held.taken.map(_.headOption)
              yield (transactions, rested, lock, node)
          asks <- held.asks
          stoodBy <- stoodBy.asks <*> stoodBy.taken
          (asked, taken) = stoodBy
          waited = asked.zip(asked.drop(1)).map((ask, next) => java.time.Duration.between(ask, next).toNanos)
        yield assertTrue(
          transactions == rested,
          asks.size == 1,
          node.isDefined,
          lock == node,
          taken.isEmpty,
          waited.size >= 9,
          waited.distinct == List(settings.standby.toNanos)
        )
      ,
      test("a follower reads every event its query selects, those appended before it started and after, in order"):
        val moved = Conformance.query(Conformance.item("BookMoved")())
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            (
              database.store(Deliveries.model),
              database.factory.backend.mproduct(_.node(UUID(0, 1), Fingerprint.stored("library")))
            ).tupled.use: (store, opened) =>
              val (backend, node) = opened
              for
                _ <- store
                  .seed(author)(bookMoved(BookMoved(BookId("1"), front, back)), shelfBuilt(ShelfBuilt(front, 4)))
                following <- Runners.follow(backend, node, moved, Position.start).take(3).compile.toList.fork
                _ <- store.seed(author)(bookMoved(BookMoved(BookId("2"), front, back)))
                _ <- store
                  .seed(author)(shelfBuilt(ShelfBuilt(back, 4)), bookMoved(BookMoved(BookId("3"), back, front)))
                followed <- following.join
              yield assertTrue(
                followed.map(_.data.hcursor.get[String]("book").toOption) == List("1", "2", "3").map(Some(_))
              )
    )

  val signals: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*

    val move = Move(BookId("1"), Deliveries.front, Deliveries.back)
    val author = Deliveries.author

    /** Whether `signals` holds one that a runner backs off. */
    def backingOff(signals: List[Signal]): Boolean = signals.exists:
      case _: Signal.Runner.BackingOff => true
      case _                           => false

    /** Whether `signals` holds one that a node took the runner lock. */
    def lockTaken(signals: List[Signal]): Boolean = signals.exists:
      case _: Signal.Runner.LockTaken => true
      case _                          => false

    suite("Signals")(
      test("a failing runner reports that it backs off, and that it resumed once its fold succeeds"):
        val fragility = Fragility()
        import fragility.*
        val fragile = RunnerId.ReadModel(Fragile.id)
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          moved <- database
            .store(fragility.model, signals = record)
            .use: store =>
              store.runners.surround:
                for
                  _ <- ZIO.succeed(failing.set(true))
                  moved <- store.execute(limitedMove)(move, author).accepted
                  _ <- until("Fragile backing off")(recorded.map(backingOff))
                  _ <- ZIO.succeed(failing.set(false))
                  _ <- until("Fragile resuming")(recorded.map(_.contains(Signal.Runner.Resumed(fragile))))
                yield moved
          reported <- recorded.map(_.collect { case signal: Signal.Runner => signal })
        yield reported match
          case List(
                Signal.Runner.LockTaken(_),
                Signal.Runner.BackingOff(readModel, position, exception, retryIn),
                resumed
              ) =>
            assertTrue(
              readModel == fragile,
              position.contains(moved.position),
              exception == classOf[IllegalStateException].getName,
              retryIn == settings.backoff.initial,
              resumed == Signal.Runner.Resumed(fragile)
            )
          case other => assertNever(s"Unexpected $other")
      ,
      test("status shows every runner's checkpoint, how long its oldest pending event waited, and who runs it"):
        val fragility = Fragility()
        import fragility.*
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          (idle, failed) <- database
            .store(fragility.model, signals = record)
            .use: store =>
              for
                idle <- store.status
                failed <- store.runners.surround:
                  for
                    _ <- ZIO.succeed(failing.set(true))
                    appended <- Clock.instant
                    moved <- store.execute(limitedMove)(move, author).accepted
                    _ <- waiting("The wait on Mentions ending")(store.await(Deliveries.Mentions, moved.position))
                    _ <- until("Fragile backing off")(recorded.map(backingOff))
                    // Retrying once, and failing again
                    _ <- advance(settings.backoff.initial)
                    asked <- Clock.instant
                    status <- store.status
                    // Qualified, as `scala.concurrent.duration.Duration` is imported
                    waited = java.time.Duration.between(appended, asked).toNanos.nanos
                  yield (moved.position, appended, waited, status)
              yield (idle, failed)
          node <- recorded.map(_.collectFirst { case Signal.Runner.LockTaken(node) => node })
        yield
          val (moved, appended, waited, status) = failed
          val mentions: RunnerId.ReadModel = RunnerId.ReadModel(Deliveries.Mentions.id)
          val fragile: RunnerId.ReadModel = RunnerId.ReadModel(Fragile.id)
          val erasure = ErasureRunner.id(fragility.model.erasing)
          val started = Status.Progress(Position.start, oldestPending = None)
          val atHead = Status.Progress(moved, oldestPending = None)
          assertTrue(
            idle == Status(
              Position.start,
              runnerLock = None,
              runners = List(
                Status.Runner.ReadModel(mentions, started, Status.State.Running),
                Status.Runner.ReadModel(fragile, started, Status.State.Running),
                Status.Runner.Erasure(erasure, started, Status.State.Running)
              )
            ),
            status.head == moved,
            node.isDefined,
            status.runnerLock == node,
            waited >= settings.backoff.initial,
            status.runners == List(
              Status.Runner.ReadModel(mentions, atHead, Status.State.Running),
              Status.Runner.ReadModel(
                fragile,
                started.copy(oldestPending = Some(waited)),
                Status.State.BackingOffAt(since = appended, moved, classOf[IllegalStateException].getName)
              ),
              Status.Runner.Erasure(erasure, atHead, Status.State.Running)
            )
          )
      ,
      test("a runner that can't reach the store reports that it backs off, and runs again once it resumed"):
        val down = AtomicReference(Set.empty[Outage.Read])
        val failed = classOf[IllegalStateException].getName
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          (factory, hint) <- Deploys.hinting(database.factory.map(Outage(_, down)))
          status <- Store[Task](Deliveries.model, factory, signals = record).use: store =>
            store.runners.surround:
              for
                _ <- until("The node taking the runner lock")(recorded.map(lockTaken))
                // Not even its checkpoint, so it can't tell where it failed
                _ <- ZIO.succeed(down.set(Set(Outage.Read.Head, Outage.Read.Checkpoint)))
                // At rest, they would find out with the next event
                _ <- hint
                _ <- until("A runner backing off where it can't tell")(recorded.map(_.exists:
                  case Signal.Runner.BackingOff(_, None, `failed`, _) => true
                  case _                                              => false))
                // Its checkpoint, where it records the failure
                _ <- ZIO.succeed(down.set(Set(Outage.Read.Head)))
                _ <- until("A runner backing off at its checkpoint")(recorded.map(_.exists:
                  case Signal.Runner.BackingOff(_, Some(Position.start), `failed`, _) => true
                  case _                                                              => false))
                _ <- ZIO.succeed(down.set(Set.empty))
                // Each runner that backed off, as one busy with a step all along never did
                _ <- until("Every runner that backed off resuming")(recorded.map: signals =>
                  signals
                    .collect { case Signal.Runner.BackingOff(readModel, _, _, _) => readModel }
                    .forall(readModel => signals.contains(Signal.Runner.Resumed(readModel))))
                status <- store.status
              yield status
        yield assertTrue(status.runners.nonEmpty, status.runners.forall(_.state == Status.State.Running))
      ,
      test("a node that loses the runner lock reports it, stops its runners, and goes on once it holds it again"):
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          lost <- Promise.make[Nothing, Unit]
          connected <- Ref.make(true)
          // Its connection is cut once the lock is lost, and it can't connect again at first
          cut = Deploys.withNodes(database.factory): node =>
            new Forwarding.Node(node):
              override def runnerLock(tenure: TenureNumber) =
                Resource.eval(ZIO.fail(Deploys.broken).unlessZIO(connected.get)) *>
                  node
                    .runnerLock(tenure)
                    .evalMap(lock => lost.isDone.map(if _ then lock else lock.as(Backend.RunnerLock(lost.await))))
          runnerSignals = recorded.map(_.collect { case signal: Signal.Runner => signal })
          (before, stopped, after) <- Store[Task](Deliveries.model, cut, signals = record).use: store =>
            val moving = store.execute(Inventory.limitedMove)(move, author).accepted
            store.runners.surround:
              for
                first <- moving
                before <- waiting("The node catching AllMoves up")(store.await(Deliveries.AllMoves, first.position))
                _ <- connected.set(false) *> lost.succeed(())
                _ <- until("The node losing the runner lock")(runnerSignals.map(_.sizeIs == 2))
                second <- store
                  .execute(Inventory.limitedMove)(move.copy(from = move.to, to = move.from), author)
                  .accepted
                stopped <- waiting("The wait for stopped runners giving up")(
                  store.await(Deliveries.AllMoves, second.position)
                )
                _ <- connected.set(true)
                after <- waiting("The node catching AllMoves up again")(
                  store.await(Deliveries.AllMoves, second.position)
                )
              yield (before, stopped, after)
          signals <- runnerSignals
          node <- recorded.map(RunnerLocks.taken(_).headOption).someOrFail(IllegalStateException("No node ran them"))
        yield assertTrue(
          before == Right(()),
          stopped == Left(Timeout(settings.timeout)),
          after == Right(()),
          signals == List(
            Signal.Runner.LockTaken(node),
            Signal.Runner.LockLost(node),
            Signal.Runner.LockTaken(node)
          )
        )
    )

  val erasure: Spec[Any, Throwable] =
    import Erasing.*
    import io.taig.grimm.Fixture.Profile
    import io.taig.grimm.Personal.Shredded

    suite("Erasure")(
      test("a wait for the erasure runner ends on a position no erasure event is at, and gives up if no runner runs"):
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            database
              .store(Erasing.model)
              .use: store =>
                for
                  _ <- store.seed(author)(introduce(ada, "Ada"))
                  position <- store.status.map(_.head)
                  unrun <- waiting("The unrun wait giving up")(store.awaitErasure(position))
                  run <- store.runners.surround(waiting("The erasure runner passing")(store.awaitErasure(position)))
                yield assertTrue(unrun == Left(Timeout(settings.timeout)), run == Right(()))
      ,
      test("a failing erasure keeps the checkpoint, records the failure at its event, and is erased again later"):
        for
          database <- MemoryDatabase.empty[Task]
          factory = database.factory
          failing <- Ref.make(true)
          fragile = Backend.Factory(
            factory.keys.map(keys =>
              Erased.recording(keys, _ => ZIO.whenZIO(failing.get)(ZIO.fail(IllegalStateException("unavailable"))).unit)
            ),
            factory.open
          )
          outcome <- (Store[Task](Erasing.model, fragile), factory.backend).tupled.use: (store, other) =>
            val registration = other.registry.map(_.get(ErasureRunner.id(Erasing.model.erasing)))
            store.runners.surround:
              for
                _ <- store.seed(author)(introduce(ada, "Ada"))
                erasure <- store.execute(eraseMember)(MemberErased(ada), author).accepted
                _ <- until("The erasure runner recording its failure")(registration.map(_.exists(_.failure.isDefined)))
                recorded <- registration
                _ <- failing.set(false)
                erased <- waiting("The erasure runner passing")(store.awaitErasure(erasure.position))
                cleared <- registration
                profile <- store.get(Directory, ada)
              yield (erasure.position, recorded, erased, cleared, profile)
          (position, recorded, erased, cleared, profile) = outcome
        yield assertTrue(
          recorded.flatMap(_.failure) ==
            Some(Backend.Failure(since = Instant.EPOCH, position, classOf[IllegalStateException].getName)),
          recorded.exists(_.checkpoint.value < position.value),
          erased == Right(()),
          cleared.flatMap(_.failure).isEmpty,
          profile == Some(Profile(Shredded(ada), None))
        )
    )

  val automations: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.BookId
    import io.taig.grimm.Fixture.Joined
    import io.taig.grimm.Fixture.joined
    import io.taig.grimm.Noticing
    import io.taig.grimm.Noticing.automaton
    import io.taig.grimm.scenario.Automations.noticesIn
    import io.taig.grimm.scenario.NoticingScenarios.*

    suite("Automations")(
      test("an automation goes on past an event whose notice is refused, and notices it once that is accepted"):
        def aside(status: Status) = Ports.attempts(status, "NoticeLoans").setAside.most
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          factory = database.factory
          (registered, refused, resumed) <- Store[Task](Noticing.model, factory, signals = record).use: store =>
            for
              registered <- store.status
              _ <- store.seed(automaton)(lend(bob, "1"), lend(bob, "2"))
              refused <- store.runners.surround:
                for
                  _ <- until("Both loans set aside")(store.status.map(aside(_).size == 2))
                  refused <- store.status
                  // Bob joins, so the notices that were refused are accepted when they are tried again
                  _ <- store.seed(automaton)(joined(Joined(bob)))
                  _ <- until("Both loans noticed")(noticesIn(factory).map(_ == 2))
                  _ <- until("Nothing set aside")(store.status.map(aside(_).isEmpty))
                yield refused
              resumed <- store.status
            yield (registered, refused, resumed)
          signals <- recorded
        yield assertTrue(
          registered.runners.filterNot(_.runner == ErasureRunner.id(Noticing.model.erasing)) ==
            List("NoticeLoans", "NoticeRareGifts").map: automation =>
              Status.Runner.Automation(
                RunnerId.Automation(automation),
                Status.Progress(Position.start, oldestPending = None),
                Status.State.Running,
                Status.Attempts.none
              ),
          aside(refused).forall(_.failure.exception == classOf[Defect.Undropped].getName),
          Ports.progress(refused).get(RunnerId.Automation("NoticeLoans")).exists(_.checkpoint == refused.head),
          (refused.runners ++ resumed.runners).forall(_.state == Status.State.Running),
          signals.collect { case signal: Signal.Runner.BackingOff => signal }.isEmpty,
          signals.collect { case Signal.Automation.Recovered("NoticeLoans", position, _) => position }.sorted ==
            aside(refused).map(_.attempted).sorted
        )
      ,
      test("an automation or a command that throws has the event set aside, and every runner goes on"):
        def aside(status: Status, automation: String) = Ports.attempts(status, automation).setAside.most
        for
          database <- MemoryDatabase.empty[Task]
          (loan, status) <- database
            .store(Noticing.broken)
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- store.status.map(_.head)
                status <- store
                  .runners((Bell = (_: BookId) => ZIO.unit))
                  .surround:
                    for
                      _ <- until("The loan set aside by both automations")(
                        store.status
                          .map(status => List("NoticeSnapped", "RingBroken").forall(aside(status, _).nonEmpty))
                      )
                      _ <- store.seed(automaton)(joined(Joined(alice)))
                      _ <- until("Every runner reaching the new head")(
                        store.status.map(status => Ports.progress(status).values.forall(_.checkpoint == status.head))
                      )
                      status <- store.status
                    yield status
              yield (loan, status)
        yield assertTrue(
          List("NoticeSnapped", "RingBroken").forall: automation =>
            aside(status, automation)
              .map(aside => aside.attempted -> aside.failure.exception) == List(
              loan -> classOf[IllegalStateException].getName
            ),
          status.runners.forall(_.state == Status.State.Running)
        )
    )

  val ports: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.BookId
    import io.taig.grimm.Noticing.automaton
    import io.taig.grimm.scenario.NoticingScenarios.*
    import Ports.*

    /** Lets `span` pass, one poll interval at a time. */
    def passing(span: FiniteDuration): Task[Unit] = within(span)(ZIO.succeed(false)).unit

    /** Ends once whatever the clock woke is done. */
    val settled: Task[Unit] = advance(Duration.Zero)

    /** The bell's pauses, which grow up to ten seconds. */
    val pausing = Store.Settings(automations =
      Map(
        "RingLoans" -> Store.Settings.Automation(pauses =
          Store.Settings.Doubling(initial = 1.second, limit = 10.seconds)
        )
      )
    )

    suite("Ports")(
      test("an event whose port doesn't answer is tried again after pauses that grow up to their limit"):
        for
          (record, recorded) <- Conformance.recording
          started <- Clock.instant
          rung <- Ref.make(List.empty[Long])
          broken <- Ref.make(true)
          ring = (_: BookId) =>
            Clock.instant.flatMap(at => rung.update(_ :+ java.time.Duration.between(started, at).toSeconds)) *>
              ZIO.whenZIO(broken.get)(ZIO.fail(Broken())).unit
          database <- MemoryDatabase.empty[Task]
          (loan, failing, after) <- database
            .store(ringing, pausing, record)
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- store.status.map(_.head)
                (failing, after) <- store
                  .runners((Bell = ring))
                  .surround:
                    for
                      _ <- passing(50.seconds)
                      failing <- rung.get
                      _ <- broken.set(false)
                      _ <- passing(30.seconds)
                      after <- rung.get
                    yield (failing, after.drop(failing.size))
              yield (loan, failing, after)
          signals <- recorded
        yield assertTrue(
          // One, two, four and eight seconds after the failures before, and then always ten
          failing == List(0L, 1L, 3L, 7L, 15L, 25L, 35L, 45L),
          after == List(55L),
          signals.collect { case Signal.Automation.SetAside("RingLoans", `loan`, failures, exception, _) =>
            failures -> exception
          } == List.range(1, failing.size + 1).map(_ -> classOf[Broken].getName),
          signals.contains(Signal.Automation.Recovered("RingLoans", loan, failures = failing.size))
        )
      ,
      test("a port that names no time is left alone for ever longer, up to half an hour, until it answers"):
        for
          // The seconds at which it rang since this was read last
          rung <- Ref.make(List.empty[Long])
          lately = settled *> rung.getAndSet(Nil)
          open <- Ref.make(false)
          ring = (_: BookId) =>
            Clock.instant.flatMap(at => rung.update(_ :+ at.getEpochSecond)) *>
              ZIO.fail(Port.NotNow()).unlessZIO(open.get).unit
          database <- MemoryDatabase.empty[Task]
          (refused, answered, anew) <- database
            .store(ringing)
            .use: store =>
              // Lends another book just before each minute is over
              def minutes(from: Int, to: Int): Task[Unit] =
                ZIO.foreachDiscard(List.range(from, to)): minute =>
                  advance(59.seconds) *> store.seed(automaton)(lend(alice, s"$minute")) *> advance(1.second)
              store.seed(automaton)(lend(alice, "0")) *> store
                .runners((Bell = ring))
                .surround:
                  for
                    _ <- minutes(1, 91)
                    refused <- lately
                    _ <- open.set(true)
                    _ <- minutes(91, 94)
                    answered <- lately
                    _ <- open.set(false)
                    _ <- minutes(94, 99)
                    anew <- lately
                  yield (refused, answered, anew)
        yield assertTrue(
          refused == List(0L, 1L, 3L, 7L, 15L, 31L, 61L).map(_ * 60),
          // Every book that was lent by then, and then each one as it is lent
          answered == List.fill(92)(91L * 60) ++ List(92L, 93L).map(_ * 60 - 1),
          anew == List(94L, 95L, 97L).map(_ * 60 - 1)
        )
      ,
      test("a port that names a time is left alone until then, whatever is appended or due, and signals say so"):
        for
          rung <- Ref.make(List.empty[(BookId, Long)])
          reported <- Ref.make(List.empty[(Signal, Long)])
          until = Instant.EPOCH.plusSeconds(600)
          ring = (book: BookId) =>
            Clock.instant.flatMap: at =>
              rung.update(_ :+ (book, at.getEpochSecond)) *>
                // The first book breaks the bell, and the second one is refused
                ZIO.fail(Broken()).when(book == BookId("1") && at.isBefore(until)) *>
                ZIO.fail(Port.NotNow(Some(until))).when(at.isBefore(until)).unit
          record = (signal: Signal) =>
            signal match
              case _: (Signal.Runner.Paused | Signal.Runner.Unpaused) =>
                Clock.instant.flatMap(at => reported.update(_ :+ (signal, at.getEpochSecond)))
              case _ => ZIO.unit
          database <- MemoryDatabase.empty[Task]
          (during, over) <- database
            .store(ringing, pausing, record)
            .use: store =>
              store.seed(automaton)(lend(alice, "1"), lend(alice, "2")) *> store
                .runners((Bell = ring))
                .surround:
                  for
                    _ <- advance(300.seconds)
                    _ <- store.seed(automaton)(lend(alice, "3"))
                    _ <- advance(299.seconds)
                    during <- store.status.map(state)
                    _ <- advance(1.second) *> settled
                    over <- store.status.map(state)
                  yield (during, over)
          rung <- rung.get
          reported <- reported.get
        yield assertTrue(
          rung.take(2) == List(BookId("1") -> 0L, BookId("2") -> 0L),
          rung.drop(2).toSet == Set(BookId("1") -> 600L, BookId("2") -> 600L, BookId("3") -> 600L),
          rung.size == 5,
          during == Some(Status.State.Paused(since = Instant.EPOCH, until)),
          over == Some(Status.State.Running),
          reported == List(Signal.Runner.Paused(runner, until) -> 0L, Signal.Runner.Unpaused(runner) -> 600L)
        )
      ,
      test(
        "an event that still fails once its automation's time is over is given up right then, and never tried again"
      ):
        for
          (record, recorded) <- Conformance.recording
          started <- Clock.instant
          rung <- Ref.make(List.empty[(BookId, Long)])
          elapsed = Clock.instant.map(at => java.time.Duration.between(started, at).toSeconds)
          ring = (book: BookId) =>
            elapsed.flatMap(second => rung.update(_ :+ (book -> second))) *>
              ZIO.fail(Broken()).when(book == BookId("1")).unit
          givenUp <- Ref.make(Option.empty[Long])
          signal = (signal: Signal) =>
            record(signal) *> elapsed
              .flatMap(second => givenUp.set(Some(second)))
              .when:
                signal match
                  case _: Signal.Automation.GivenUp => true
                  case _                            => false
              .unit
          database <- MemoryDatabase.empty[Task]
          (loan, status) <- database
            .store(GivingUp.patient, pausing, signal)
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- store.status.map(_.head)
                status <- store
                  .runners((Bell = ring))
                  .surround:
                    for
                      _ <- passing(5.seconds)
                      // One that comes meanwhile is handled as it always is
                      _ <- store.seed(automaton)(lend(alice, "2"))
                      _ <- passing(60.seconds)
                      status <- store.status
                    yield status
              yield (loan, status)
          rung <- rung.get
          givenUp <- givenUp.get
          signals <- recorded
        yield assertTrue(
          // One, two and four seconds after the failures before, and then as the time is over
          rung.collect { case (BookId("1"), second) => second } == List(0L, 1L, 3L, 7L, 10L),
          rung.count { case (book, _) => book == BookId("2") } == 1,
          givenUp == Some(10L),
          signals.collect { case signal: Signal.Automation.GivenUp => signal } ==
            List(Signal.Automation.GivenUp("RingLoans", loan, failures = 5, classOf[Broken].getName)),
          Ports.attempts(status, "RingLoans") == Status.Attempts.none,
          status.runners.forall(_.state == Status.State.Running)
        )
      ,
      test("a store that fails once the port answered makes the runner back off ever longer, and sets nothing aside"):
        for
          (record, recorded) <- Conformance.recording
          rung <- Ref.make(0)
          down <- Ref.make(true)
          database <- MemoryDatabase.empty[Task]
          failing = database.factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) =
                        ZIO.whenZIO(down.get)(ZIO.fail(IllegalStateException("The disk is full"))) *>
                          transaction.deleteEntry(runner, taken)
          (calls, status, after) <- Store[Task](ringing, failing, signals = record).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store
              .runners((Bell = (_: BookId) => rung.update(_ + 1)))
              .surround:
                for
                  // At the start, and one, three, seven, 15 and 31 seconds later
                  _ <- passing(60.seconds)
                  calls <- rung.get
                  status <- store.status
                  _ <- down.set(false)
                  _ <- passing(60.seconds)
                  after <- store.status
                yield (calls, status, after)
          signals <- recorded
        yield assertTrue(
          calls == 6,
          state(status).exists:
            case Status.State.BackingOff(_, exception) => exception == classOf[IllegalStateException].getName
            case _                                     => false
          ,
          Ports.attempts(status, "RingLoans").setAside == Status.SetAside.nothing,
          signals.collect { case Signal.Runner.BackingOff(`runner`, _, _, retryIn) => retryIn } ==
            List(1, 2, 4, 8, 16, 32).map(_.seconds),
          signals.count(_ == Signal.Runner.Resumed(runner)) == 1,
          state(after) == Some(Status.State.Running)
        )
      ,
      test("a pause that begins just as a runner recovers is kept, and doesn't keep it from recovering"):
        val pause = Backend.Pause(since = Instant.EPOCH, until = Instant.EPOCH.plusSeconds(3600), refusals = 1)
        for
          down <- Ref.make(true)
          begun <- Ref.make(false)
          database <- MemoryDatabase.empty[Task]
          meddling = database.factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def deleteEntry(id: RunnerId, taken: Backend.Entry.Taken) =
                        ZIO.whenZIO(down.get)(ZIO.fail(IllegalStateException("The disk is full"))) *>
                          transaction.deleteEntry(id, taken)

                      // The first time that a failure is cleared, the pause begins right before
                      override def swap(
                          id: RunnerId,
                          from: Option[Backend.Registration],
                          next: Option[Backend.Registration]
                      ) =
                        val recovering = from.exists(_.failure.isDefined) && next.exists(_.failure.isEmpty)
                        transaction
                          .swap(id, from, from.map(_.copy(pause = Some(pause))))
                          .whenZIO(if recovering then begun.getAndSet(true).map(!_) else ZIO.succeed(false)) *>
                          transaction.swap(id, from, next)
          after <- Store[Task](ringing, meddling).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store
              .runners((Bell = (_: BookId) => ZIO.unit))
              .surround:
                passing(2.seconds) *> down.set(false) *> passing(5.seconds) *> store.status
        yield assertTrue(state(after) == Some(Status.State.Paused(pause.since, pause.until)))
      ,
      test("a slow event holds neither the checkpoint nor later ones, and a crash repeats nothing but it"):
        for
          database <- MemoryDatabase.empty[Task]
          factory = database.factory
          rung <- Ref.make(List.empty[BookId])
          // An answer that never comes, until the runners stop
          stuck <- Promise.make[Nothing, Unit]
          slow = (book: BookId) => rung.update(_ :+ book) *> stuck.await.when(book == BookId("1")).unit
          (head, reached) <- Store[Task](ringing, factory, bell(concurrency = 2)).use: store =>
            store.seed(automaton)(lend(alice, "0"), lend(alice, "1"), lend(alice, "2")) *> store
              .runners((Bell = slow))
              .surround:
                for
                  _ <- until("The bell rung for every loan")(rung.get.map(_.size == 3))
                  // One that comes later isn't held up either
                  _ <- store.seed(automaton)(lend(alice, "3"))
                  _ <- until("The bell rung for the new loan")(rung.get.map(_.contains(BookId("3"))))
                  _ <- advance(settings.poll)
                  head <- store.status.map(_.head)
                  reached <- checkpoint(factory)
                yield (head, reached)
          // The runners stopped while the slow event was still being handled, as a crash stops them
          _ <- rung.set(Nil)
          _ <- Store[Task](ringing, factory, bell(concurrency = 2)).use(_.settle((Bell = recording(rung))))
          again <- rung.get
        yield assertTrue(reached == Some(head), again == List(BookId("1")))
      ,
      test("the runners stop after three seconds if the store doesn't answer as they take back what they cut off"):
        for
          hanging <- Ref.make(false)
          rung <- Ref.make(0)
          database <- MemoryDatabase.empty[Task]
          silent = database.factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                ZIO.never.whenZIO(hanging.get) *> backend.transaction(body)
          (before, after) <- Store[Task](Noticing.bells, silent).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              running <- Handovers.opened(store.runners((Bell = (_: BookId) => rung.update(_ + 1) *> ZIO.never)))
              // Both automations ring for the loan, and they take back at the same time
              _ <- Handovers.eventually(rung.get.map(_ == 2))
              closing <- hanging.set(true) *> running.close.fork
              stopped = closing.poll.map(_.isDefined)
              before <- settled *> advance(2900.milliseconds) *> stopped
              after <- advance(100.milliseconds) *> settled *> stopped
              _ <- closing.join.when(after)
            yield (before, after)
        yield assertTrue(!before, after)
      ,
      test("the runners stop after three seconds if the store doesn't answer what one of them asked it"):
        for
          database <- MemoryDatabase.empty[Task]
          silence <- Silence.make
          (factory, hint) <- Deploys.hinting(silence.over(database.factory))
          (before, after) <- Store[Task](ringing, factory).use: store =>
            for
              running <- Handovers.opened(store.runners((Bell = (_: BookId) => ZIO.unit)))
              _ <- settled *> silence.begin *> hint *> settled
              closing <- running.close.fork
              stopped = closing.poll.map(_.isDefined)
              before <- settled *> advance(2900.milliseconds) *> stopped
              after <- advance(100.milliseconds) *> settled *> stopped
              _ <- silence.end *> closing.join
            yield (before, after)
        yield assertTrue(!before, after)
      ,
      test("a store closes after three seconds if its backend doesn't answer as it is closed"):
        for
          database <- MemoryDatabase.empty[Task]
          silence <- Silence.make
          closing = Backend.Factory[Task](
            database.factory.keys,
            readModels => Resource.onFinalize[Task](silence.ask) *> database.factory.open(readModels)
          )
          opened <- Handovers.opened(Store[Task](ringing, closing))
          closing <- silence.begin *> opened.close.fork
          closed = closing.poll.map(_.isDefined)
          before <- settled *> advance(2900.milliseconds) *> closed
          after <- advance(100.milliseconds) *> settled *> closed
          _ <- silence.end *> closing.join
        yield assertTrue(!before, after)
      ,
      test("the runners never run an automation switched off, while they run every other runner"):
        for
          database <- MemoryDatabase.empty[Task]
          rung <- Ref.make(List.empty[BookId])
          (status, books) <- Store[Task](ringing, database.factory, bell(enabled = false)).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              status <- store
                .runners((Bell = recording(rung)))
                .surround:
                  until("The erasure runner reaching the head")(store.status.map: status =>
                    Ports
                      .progress(status)
                      .get(ErasureRunner.id(ringing.erasing))
                      .exists(_.checkpoint == status.head)) *>
                    advance(settings.timeout) *> store.status
              books <- rung.get
            yield (status, books)
        yield assertTrue(
          books.isEmpty,
          state(status) == Some(Status.State.Disabled),
          Ports.progress(status).get(runner).map(_.checkpoint) == Some(Position.start)
        )
    )

  val resting: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Deliveries.*

    val move = Move(BookId("1"), front, back)

    suite("Resting")(
      test("runners at rest ask the backend nothing until something is appended, which wakes them at once"):
        for
          database <- MemoryDatabase.empty[Task]
          (factory, asked) <- counted(database.factory)
          (before, rested, started, ended, mentioned, moves) <- Store[Task](Deliveries.model, factory).use: store =>
            store.runners.surround:
              for
                _ <- settled
                before <- asked
                _ <- advance(59.minutes)
                rested <- asked
                started <- Clock.instant
                _ <- store.execute(Inventory.limitedMove)(move, author).accepted
                _ <- settled
                ended <- Clock.instant
                mentioned <- store.get(Mentions, front)
                moves <- store.get(AllMoves)
              yield (before, rested, started, ended, mentioned, moves)
        yield assertTrue(before > 0, rested == before, ended == started, mentioned == 1, moves == 1)
      ,
      test("what is appended while a runner takes its last look is handled without the clock moving on"):
        for
          database <- MemoryDatabase.empty[Task]
          interleave <- Ref.make[Task[Unit]](ZIO.unit)
          // Every look finds the head first, and what is appended after that isn't there for it
          looking = database.factory.map: backend =>
            new Forwarding(backend):
              override val head = backend.head <* interleave.getAndSet(ZIO.unit).flatten
          (factory, hint) <- Deploys.hinting(looking)
          (others, after) <- Store[Task](Deliveries.model, factory).use: store =>
            /** How many runners are at the head. */
            val atHead = store.status.map(status => Ports.progress(status).values.count(_.checkpoint == status.head))
            store.runners.surround:
              for
                _ <- settled
                others <- Promise.make[Nothing, Int]
                // The other three handle it, and by then everybody was told of it
                _ <- interleave.set(
                  store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))) *>
                    Handovers.eventually(atHead.map(_ == 3)) *> Handovers.meanwhile *>
                    atHead.flatMap(others.succeed(_)).unit
                )
                // It wakes the runners although there is nothing to do, so the first one to look takes its last look
                _ <- hint
                others <- others.await
                _ <- settled
                after <- atHead
              yield (others, after)
        yield assertTrue(others == 3, after == 4)
      ,
      test("an event that was set aside is tried when it is due, and until then, its runner asks for nothing"):
        import Ports.*
        val pauses = Store.Settings.Doubling(initial = 30.minutes, limit = 30.minutes)
        val pausing = Store.Settings(automations = Map("RingLoans" -> Store.Settings.Automation(pauses = pauses)))
        for
          database <- MemoryDatabase.empty[Task]
          (factory, asked) <- counted(database.factory)
          started <- Clock.instant
          rung <- Ref.make(List.empty[FiniteDuration])
          ring = (_: BookId) => since(started).flatMap(at => rung.update(_ :+ at)) *> ZIO.fail(Broken())
          (before, rested, once, twice) <- Store[Task](ringing, factory, pausing).use: store =>
            store.seed(Noticing.automaton)(NoticingScenarios.lend(NoticingScenarios.alice, "1")) *> store
              .runners((Bell = ring))
              .surround:
                for
                  _ <- settled
                  before <- asked
                  _ <- advance(30.minutes - 1.millisecond)
                  rested <- asked
                  once <- rung.get
                  _ <- advance(1.millisecond)
                  twice <- rung.get
                yield (before, rested, once, twice)
        yield assertTrue(rested == before, once == List(Duration.Zero), twice == List(Duration.Zero, 30.minutes))
      ,
      test("an event that fails while its runner rests already is tried again once its pause is over"):
        import Ports.*
        for
          database <- MemoryDatabase.empty[Task]
          started <- Clock.instant
          rung <- Ref.make(List.empty[FiniteDuration])
          ring = (_: BookId) =>
            since(started).flatMap(at => rung.update(_ :+ at)) *> ZIO.sleep(zio.Duration.fromScala(10.minutes)) *>
              ZIO.fail(Broken())
          rung <- database
            .store(ringing, bell(concurrency = 2))
            .use: store =>
              store.seed(Noticing.automaton)(NoticingScenarios.lend(NoticingScenarios.alice, "1")) *>
                store.runners((Bell = ring)).surround(advance(10.minutes + 1.second) *> rung.get)
        yield assertTrue(rung == List(Duration.Zero, 10.minutes + 1.second))
      ,
      test("an automation whose port asks to be left alone rests until that time, however long its event is due"):
        import Ports.*
        for
          database <- MemoryDatabase.empty[Task]
          (factory, asked) <- counted(database.factory)
          started <- Clock.instant
          rung <- Ref.make(List.empty[FiniteDuration])
          // The runner rests already when the bell asks for it
          ring = (_: BookId) =>
            since(started).flatMap(at => rung.update(_ :+ at)) *> ZIO.sleep(zio.Duration.fromScala(10.minutes)) *>
              ZIO.fail(Port.NotNow(Some(started.plusSeconds(30 * 60))))
          (before, rested, once, twice) <- Store[Task](ringing, factory, bell(concurrency = 2)).use: store =>
            store.seed(Noticing.automaton)(NoticingScenarios.lend(NoticingScenarios.alice, "1")) *> store
              .runners((Bell = ring))
              .surround:
                for
                  _ <- advance(10.minutes) *> settled
                  before <- asked
                  _ <- advance(20.minutes - 1.millisecond)
                  rested <- asked
                  once <- rung.get
                  _ <- advance(1.millisecond)
                  twice <- rung.get
                yield (before, rested, once, twice)
        yield assertTrue(rested == before, once == List(Duration.Zero), twice == List(Duration.Zero, 30.minutes))
      ,
      test("a store that fails at an event while its runner rests already makes the runner back off at once"):
        import Ports.*
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          failing = database.factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) =
                        ZIO.fail(IllegalStateException("The disk is full"))
          (before, after) <- Store[Task](ringing, failing, bell(concurrency = 2), record).use: store =>
            val backingOff = recorded.map(_.exists { case _: Signal.Runner.BackingOff => true; case _ => false })
            store.seed(Noticing.automaton)(NoticingScenarios.lend(NoticingScenarios.alice, "1")) *> store
              .runners((Bell = (_: BookId) => ZIO.sleep(zio.Duration.fromScala(10.minutes))))
              .surround:
                for
                  _ <- advance(10.minutes - 1.millisecond)
                  before <- backingOff
                  _ <- advance(1.millisecond)
                  after <- backingOff
                yield (before, after)
        yield assertTrue(!before, after)
      ,
      test("runners that heard of nothing for an hour look once, which finds what they weren't told of"):
        for
          database <- MemoryDatabase.empty[Task]
          deaf = Deploys.withNodes(database.factory): node =>
            new Forwarding.Node(node):
              override val appended = node.appended.take(1) ++ Stream.never[Task]
          (factory, asked) <- counted(deaf)
          (missed, before, rested, moves, looked, restedAgain) <- Store[Task](Deliveries.model, factory).use: store =>
            store.runners.surround:
              for
                _ <- settled
                _ <- store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back)))
                _ <- settled
                missed <- store.get(AllMoves)
                before <- asked
                _ <- advance(1.hour - 1.millisecond)
                rested <- asked
                _ <- advance(1.millisecond)
                moves <- store.get(AllMoves)
                looked <- asked
                _ <- advance(1.hour - 1.millisecond)
                restedAgain <- asked
              yield (missed, before, rested, moves, looked, restedAgain)
        yield assertTrue(missed == 0, rested == before, moves == 1, restedAgain == looked)
      ,
      test("a follower at rest asks the backend nothing until something is appended, which it reads at once"):
        for
          database <- MemoryDatabase.empty[Task]
          (factory, asked) <- counted(database.factory)
          read <- Ref.make(0)
          (before, rested, started, ended) <- (
            database.store(Deliveries.model),
            factory.backend.mproduct(_.node(UUID(0, 1), Fingerprint.stored("library")))
          ).tupled.use: (store, opened) =>
            val (backend, node) = opened
            Runners
              .follow(backend, node, Query.All, Position.start)
              .evalMap(_ => read.update(_ + 1))
              .compile
              .drain
              .forkScoped
              .zipRight:
                for
                  _ <- settled
                  before <- asked
                  _ <- advance(59.minutes)
                  rested <- asked
                  started <- Clock.instant
                  _ <- store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back)))
                  _ <- settled
                  ended <- Clock.instant
                yield (before, rested, started, ended)
              .provideSomeLayer(zio.Scope.default)
          followed <- read.get
        yield assertTrue(before > 0, rested == before, ended == started, followed == 1)
    )

  /** When a job takes its rows. The supplier of each test says when it was asked, and for which book. */
  val jobs: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.BookId
    import io.taig.grimm.Fixture.Joined
    import io.taig.grimm.Fixture.joined
    import Noticing.automaton
    import WorkingOff.*
    import io.taig.grimm.Wishing.{ordering as _, *}
    import io.taig.grimm.scenario.WishingScenarios.bob

    /** What the supplier was asked for, and when, each time since the test began. */
    final class Asked(asked: Ref[List[(String, FiniteDuration)]]):
      val all: UIO[List[(String, FiniteDuration)]] = asked.get

      /** Answers each request as `answer` does, once it is recorded. */
      def supply(answer: BookId => Task[Int]): BookId => Task[Int] = book =>
        since(Instant.EPOCH).flatMap(at => asked.update(_ :+ (book.value -> at))) *> answer(book)

      /** Answers each request at once. */
      val supply: BookId => Task[Int] = supply(_ => ZIO.succeed(7))

    val asked: UIO[Asked] = Ref.make(List.empty[(String, FiniteDuration)]).map(Asked(_))

    suite("Jobs")(
      test(
        "a row that is due is taken as soon as it is asked for, and until the next one is, the job asks for nothing"
      ):
        for
          database <- MemoryDatabase.empty[Task]
          (factory, operations) <- counted(database.factory)
          asked <- asked
          (before, rested, early) <- Store[Task](placings, factory).use: store =>
            store
              .runners((Supplier = asked.supply))
              .surround:
                for
                  _ <- advance(1.minute) *> store.seed(automaton)(wishes("1"), wishes("2", due = after(31.minutes)))
                  _ <- settled
                  before <- operations
                  _ <- advance(30.minutes - 1.millisecond)
                  rested <- operations
                  early <- asked.all
                  _ <- advance(1.millisecond)
                yield (before, rested, early)
          all <- asked.all
        yield assertTrue(
          rested == before,
          early == List("1" -> 1.minute),
          all == List("1" -> 1.minute, "2" -> 31.minutes)
        )
      ,
      test("each row is taken when it is due, also if it is asked for while the job rests until a later one is"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          _ <- database
            .store(placings)
            .use: store =>
              store.seed(automaton)(
                wishes("day", priority = 9, due = after(1.day)),
                wishes("minute", due = after(1.minute)),
                wishes("hour", priority = 3, due = after(1.hour))
              ) *> store
                .runners((Supplier = asked.supply))
                .surround:
                  advance(30.minutes) *> store.seed(automaton)(wishes("between", due = after(45.minutes))) *>
                    advance(15.minutes) *> advance(15.minutes) *> advance(23.hours)
          all <- asked.all
        yield assertTrue(all == List("minute" -> 1.minute, "between" -> 45.minutes, "hour" -> 1.hour, "day" -> 1.day))
      ,
      test(
        "a row that fails is tried when its pause is over, and until then, the job goes on and then asks for nothing"
      ):
        val pauses = Store.Settings.Doubling(initial = 30.minutes, limit = 30.minutes)
        for
          database <- MemoryDatabase.empty[Task]
          (factory, operations) <- counted(database.factory)
          asked <- asked
          supply = asked.supply(book => if book.value == "1" then ZIO.fail(Closed()) else ZIO.succeed(7))
          settings = Store.Settings(jobs = Map("PlaceOrders" -> Store.Settings.Job(pauses = pauses)))
          (before, rested, once) <- Store[Task](placings, factory, settings).use: store =>
            store.seed(automaton)(wishes("1", priority = 2), wishes("2")) *> store
              .runners((Supplier = supply))
              .surround:
                for
                  _ <- settled
                  before <- operations
                  _ <- advance(30.minutes - 1.millisecond)
                  rested <- operations
                  once <- asked.all
                  _ <- advance(1.millisecond)
                yield (before, rested, once)
          all <- asked.all
        yield assertTrue(
          rested == before,
          once == List("1" -> Duration.Zero, "2" -> Duration.Zero),
          all == once :+ ("1" -> 30.minutes)
        )
      ,
      test("a slow row holds up no other, and if it fails while the job rests, it is tried again after its pause"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          supply = asked.supply: book =>
            if book.value == "slow" then ZIO.sleep(zio.Duration.fromScala(10.minutes)) *> ZIO.fail(Closed())
            else ZIO.succeed(7)
          _ <- database
            .store(placings, pausing(concurrency = 2))
            .use: store =>
              store.seed(automaton)(wishes("slow", priority = 2), wishes("1")) *>
                store
                  .runners((Supplier = supply))
                  .surround(
                    advance(5.minutes) *>
                      store.seed(automaton)(wishes("2")) *> advance(5.minutes) *> advance(1.second)
                  )
          all <- asked.all
        yield assertTrue(
          all.take(2).toSet == Set("slow" -> Duration.Zero, "1" -> Duration.Zero),
          all.drop(2) == List("2" -> 5.minutes, "slow" -> (10.minutes + 1.second))
        )
      ,
      test("a job whose port asks to be left alone until a time takes no row before it, whatever is due or asked for"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          refusing <- Ref.make(true)
          supply = asked.supply: _ =>
            refusing.get.flatMap(if _ then ZIO.fail(Port.NotNow(Some(after(30.minutes)))) else ZIO.succeed(7))
          _ <- database
            .store(placings)
            .use: store =>
              store.seed(automaton)(wishes("1"), wishes("2", due = after(10.minutes))) *> store
                .runners((Supplier = supply))
                .surround:
                  advance(20.minutes) *> store.seed(automaton)(wishes("3", priority = 3)) *> refusing.set(false) *>
                    advance(10.minutes - 1.millisecond) *> advance(1.millisecond)
          all <- asked.all
        yield assertTrue(
          all == List("1" -> Duration.Zero, "3" -> 30.minutes, "1" -> 30.minutes, "2" -> 30.minutes)
        )
      ,
      test("a row whose attempts all failed is given up at the time of the last one, after pauses that double"):
        for
          database <- MemoryDatabase.empty[Task]
          (factory, operations) <- counted(database.factory)
          asked <- asked
          givenUp <- Ref.make(List.empty[FiniteDuration])
          timed = (signal: Signal) =>
            signal match
              case _: Signal.Job.GivenUp => since(Instant.EPOCH).flatMap(at => givenUp.update(_ :+ at))
              case _                     => ZIO.unit
          (before, rested, open) <- Store[Task](tireless, factory, signals = timed).use: store =>
            store
              .runners((Supplier = asked.supply(_ => ZIO.fail(Closed()))))
              .surround:
                for
                  _ <- store.seed(automaton)(wishes("1")) *> advance(10.minutes)
                  before <- operations
                  _ <- advance(49.minutes)
                  rested <- operations
                  open <- store.get(OpenWishes, WishId("1"))
                yield (before, rested, open)
          all <- asked.all
          givenUp <- givenUp.get
        yield assertTrue(
          all.map((_, at) => at.toSeconds) == List(0L, 1L, 3L, 7L, 15L, 31L, 63L, 127L, 255L, 511L),
          givenUp == List(511.seconds),
          !open.open,
          rested == before
        )
      ,
      test("a last command that fails is issued again every hour, and until then, the job asks for nothing"):
        for
          database <- MemoryDatabase.empty[Task]
          (factory, operations) <- counted(database.factory)
          asked <- asked
          failed <- Ref.make(List.empty[(Int, FiniteDuration)])
          timed = (signal: Signal) =>
            signal match
              case Signal.Job.GivingUpFailed(_, _, _, failures, _, _) =>
                since(Instant.EPOCH).flatMap(at => failed.update(_ :+ (failures -> at)))
              case _ => ZIO.unit
          // Bob never joined, so his wish can't be denied
          (before, rested, open) <- Store[Task](ordering, factory, signals = timed).use: store =>
            store
              .runners((Supplier = asked.supply(_ => ZIO.fail(Closed()))))
              .surround:
                for
                  _ <- store.seed(automaton)(wishes("1", member = bob)) *> advance(1.minute)
                  before <- operations
                  _ <- advance(58.minutes)
                  rested <- operations
                  _ <- advance(1.hour) *> store.seed(automaton)(joined(Joined(bob))) *> advance(1.hour)
                  open <- store.get(OpenWishes, WishId("1"))
                yield (before, rested, open)
          all <- asked.all
          failed <- failed.get
        yield assertTrue(
          all.map((_, at) => at) == List(0.seconds, 1.second, 3.seconds),
          failed == List(4 -> 3.seconds, 5 -> (1.hour + 3.seconds)),
          rested == before,
          !open.open
        )
      ,
      test("the runners never run a job that is switched off, while they run every other runner"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          open <- database
            .store(placings, pausing(enabled = false))
            .use: store =>
              store
                .runners((Supplier = asked.supply))
                .surround(store.seed(automaton)(wishes("1")) *> advance(2.hours) *> store.get(OpenWishes, WishId("1")))
          all <- asked.all
        yield assertTrue(all.isEmpty, open.open)
      ,
      test(
        "a store that fails once the port answered makes the job back off ever longer, and its row waits for nothing"
      ):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          (record, recorded) <- Conformance.recording
          down <- Ref.make(true)
          failing = database.factory.map: backend =>
            new Forwarding(backend):
              override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                ZIO.whenZIO(down.get)(ZIO.fail(IllegalStateException("The disk is full"))) *> backend.appending(body)
          open <- Store[Task](placings, failing, signals = record).use: store =>
            down.set(false) *> store.seed(automaton)(wishes("1")) *> down.set(true) *> store
              .runners((Supplier = asked.supply))
              .surround(
                advance(7.seconds) *> down.set(false) *> advance(1.minute) *> store.get(OpenWishes, WishId("1"))
              )
          all <- asked.all
          signals <- recorded
        yield assertTrue(
          signals.exists:
            case Signal.Runner.BackingOff(WorkingOff.runner, _, _, _) => true
            case _                                                    => false
          ,
          all.size >= 3,
          all.map((_, at) => at).distinct == all.map((_, at) => at),
          !open.open
        )
      ,
      test(
        "what the store failed a job with is no longer shown once the job works again, also if another node runs it by then"
      ):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          (record, recorded) <- Conformance.recording
          failing = database.factory.map: backend =>
            new Forwarding(backend):
              override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                ZIO.fail(IllegalStateException("The disk is full"))
          state = (status: Status) => status.runners.find(_.runner == WorkingOff.runner).map(_.state)
          _ <- database.store(placings).use(_.seed(automaton)(wishes("1")))
          before <- Store[Task](placings, failing).use: store =>
            store.runners((Supplier = asked.supply)).surround(settled *> store.status).map(state)
          after <- Store[Task](placings, database.factory, signals = record).use: store =>
            store.runners((Supplier = asked.supply)).surround(settled *> store.status).map(state)
          signals <- recorded
        yield assertTrue(
          before == Some(Status.State.BackingOff(since = Instant.EPOCH, classOf[IllegalStateException].getName)),
          after == Some(Status.State.Running),
          signals.contains(Signal.Runner.Resumed(WorkingOff.runner))
        )
      ,
      test("a job has failed since its first failure, also if the store couldn't record that one"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          silent <- Ref.make(true)
          failing = database.factory.map: backend =>
            new Forwarding(backend):
              override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                ZIO.fail(IllegalStateException("The disk is full"))

              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def swap(
                          id: RunnerId,
                          from: Option[Backend.Registration],
                          next: Option[Backend.Registration]
                      ) =
                        ZIO.whenZIO(silent.get)(ZIO.fail(IllegalStateException("The disk is full"))) *>
                          transaction.swap(id, from, next)
          _ <- database.store(placings).use(_.seed(automaton)(wishes("1")))
          (before, after) <- Store[Task](placings, failing).use: store =>
            val state = store.status.map(_.runners.find(_.runner == WorkingOff.runner).map(_.state))
            advance(1.minute) *> store
              .runners((Supplier = asked.supply))
              .surround:
                (advance(10.seconds) *> state <* silent.set(false)) <*> (advance(1.minute) *> state)
        yield assertTrue(
          before == Some(Status.State.Running),
          after == Some(
            Status.State.BackingOff(since = Instant.EPOCH.plusSeconds(60), classOf[IllegalStateException].getName)
          )
        )
      ,
      test("what the store failed a job with is cleared after all if the store fails once more just as it is cleared"):
        for
          database <- MemoryDatabase.empty[Task]
          asked <- asked
          placed <- Ref.make(false)
          cleared <- Ref.make(false)
          // The first time that it is asked for
          failing = (done: Ref[Boolean]) =>
            ZIO.whenZIO(done.getAndSet(true).map(!_))(ZIO.fail(IllegalStateException("The disk is full")))
          faltering = database.factory.map: backend =>
            new Forwarding(backend):
              override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                failing(placed) *> backend.appending(body)
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def swap(
                          id: RunnerId,
                          from: Option[Backend.Registration],
                          next: Option[Backend.Registration]
                      ) =
                        failing(cleared).when(from.exists(_.failure.isDefined) && next.exists(_.failure.isEmpty)) *>
                          transaction.swap(id, from, next)
          _ <- database.store(placings).use(_.seed(automaton)(wishes("1")))
          (before, after) <- Store[Task](placings, faltering).use: store =>
            val state = store.status.map(_.runners.find(_.runner == WorkingOff.runner).map(_.state))
            store
              .runners((Supplier = asked.supply))
              .surround:
                (settled *> state) <*> (advance(1.second) *> advance(1.minute) *> state)
          cleared <- cleared.get
        yield assertTrue(
          before == Some(Status.State.BackingOff(since = Instant.EPOCH, classOf[IllegalStateException].getName)),
          after == Some(Status.State.Running),
          cleared
        )
    ) @@ TestAspect.timeout(Handovers.limit)

  override val spec: Spec[TestEnvironment, Any] =
    suite("RunnerTimingTest")(runners, signals, erasure, automations, ports, resting, jobs)
