package io.taig.grimm.store.memory

import cats.syntax.all.*
import io.taig.grimm.Position
import io.taig.grimm.scenario.Conformance
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Conformance.takingAt
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Erased
import io.taig.grimm.scenario.Erasing
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Fragility
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.Outage
import io.taig.grimm.scenario.Ports
import io.taig.grimm.scenario.takeRunnerLock
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.ErasureRunner
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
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

/** When a store's runners run, on the in-memory store under the test clock and with the default settings: the runner
  * lock's lease, its renewal and its failover to a standby, polling, backing off, waits and their timeouts, and the
  * signals and status that report them. Only the in-memory store keeps a test clock deterministic, as nothing in it
  * waits for I/O that a test clock would move on without (ADR 0030).
  */
object RunnerTimingTest extends ZIOSpecDefault:
  /** The settings every store here runs with: the defaults, as production runs them. */
  val settings: Store.Settings = Store.Settings.default

  /** Advances the test clock by `duration`. */
  def advance(duration: FiniteDuration): UIO[Unit] =
    // Qualified, as `scala.concurrent.duration.Duration` is imported
    TestClock.adjust(zio.Duration.fromScala(duration))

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
          held <- Ref.make(Option.empty[(UUID, Instant)])
          taken <- Ref.make(Option.empty[(UUID, Instant)])
          holding = database.store(Deliveries.model, signals = takingAt(held))
          standingBy = database.store(Deliveries.model, signals = takingAt(taken))
          (before, after, moves) <- (holding, standingBy).tupled.use: (holder, standby) =>
            for
              (_, stop) <- holder.runners.allocated
              first <- holder.execute(Inventory.limitedMove)(move, author).accepted
              before <- waiting("The holder catching AllMoves up")(holder.await(AllMoves, first.position))
              after <- standby.runners.surround:
                for
                  _ <- stop
                  _ <- until("The standby taking the runner lock")(taken.get.map(_.isDefined))
                  second <- holder.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                  after <- waiting("The standby catching AllMoves up")(standby.await(AllMoves, second.position))
                yield after
              moves <- standby.get(AllMoves)
            yield (before, after, moves)
          holder <- held.get.map(_.map(_._1))
          standby <- taken.get.map(_.map(_._1))
        yield assertTrue(
          before == Right(()),
          after == Right(()),
          moves == 2,
          holder.isDefined,
          standby.isDefined,
          holder != standby
        )
      ,
      test("a node renews the runner lock while it runs, so a standby never takes it, however long it waits"):
        for
          database <- MemoryDatabase.empty[Task]
          held <- Ref.make(Option.empty[(UUID, Instant)])
          taken <- Ref.make(Option.empty[(UUID, Instant)])
          holder = database.store(Inventory.model, signals = takingAt(held))
          standby = database.store(Inventory.model, signals = takingAt(taken))
          lock <- (holder, standby).tupled.use: (holder, standby) =>
            holder.runners.surround:
              until("The holder taking the runner lock")(held.get.map(_.isDefined)) *>
                standby.runners.surround:
                  // Three leases, any of which the standby would take over if the holder didn't renew it
                  within(settings.lease * 3)(taken.get.map(_.isDefined)) *> standby.status.map(_.runnerLock)
          holder <- held.get.map(_.map(_._1))
          standby <- taken.get.map(_.map(_._1))
        yield assertTrue(holder.isDefined, lock == holder, standby.isEmpty)
      ,
      test("a standby takes the runner lock once its holder's lease expired, if the holder never released it"):
        for
          database <- MemoryDatabase.empty[Task]
          held <- Ref.make(Option.empty[(UUID, Instant)])
          taken <- Ref.make(Option.empty[(UUID, Instant)])
          // A node that crashed, which never releases the lock
          crashing = database.factory.map: backend =>
            new Forwarding(backend):
              override def releaseRunnerLock(node: UUID): Task[Unit] = ZIO.unit
          holder = Store[Task](Inventory.model, crashing, signals = takingAt(held))
          standby = database.store(Inventory.model, signals = takingAt(taken))
          (holder, expiring, expired) <- (holder, standby).tupled.use: (holder, standby) =>
            for
              _ <- holder.runners.surround(until("The holder taking the runner lock")(held.get.map(_.isDefined)))
              (holder, at) <- held.get.someOrFail(IllegalStateException("No node took the runner lock"))
              (expiring, expired) <- standby.runners.surround:
                for
                  // The lease holds up to its very expiry
                  _ <- TestClock.setTime(at.plusNanos(settings.lease.toNanos))
                  expiring <- standby.status.map(_.runnerLock)
                  _ <- until("The standby taking the runner lock")(taken.get.map(_.isDefined))
                  expired <- standby.status.map(_.runnerLock)
                yield (expiring, expired)
            yield (holder, expiring, expired)
          standby <- taken.get.map(_.map(_._1))
        yield assertTrue(expiring.contains(holder), standby.isDefined, expired == standby)
      ,
      test("a follower reads every event its query selects, those appended before it started and after, in order"):
        val moved = Conformance.query(Conformance.item("BookMoved")())
        MemoryDatabase
          .empty[Task]
          .flatMap: database =>
            (database.store(Deliveries.model), database.factory.open(Store.readModels(Deliveries.model))).tupled.use:
              (store, backend) =>
                for
                  _ <- store
                    .seed(author)(bookMoved(BookMoved(BookId("1"), front, back)), shelfBuilt(ShelfBuilt(front, 4)))
                  following <- Runners.follow(backend, moved, Position.start, settings.poll).take(3).compile.toList.fork
                  _ <- store.seed(author)(bookMoved(BookMoved(BookId("2"), front, back)))
                  _ <- store
                    .seed(author)(shelfBuilt(ShelfBuilt(back, 4)), bookMoved(BookMoved(BookId("3"), back, front)))
                  followed <- waiting("The follower reading three moves")(following.join)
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
                  yield (moved.position, waited, status)
              yield (idle, failed)
          node <- recorded.map(_.collectFirst { case Signal.Runner.LockTaken(node) => node })
        yield
          val (moved, waited, status) = failed
          val (mentions, fragile) = (RunnerId.ReadModel(Deliveries.Mentions.id), RunnerId.ReadModel(Fragile.id))
          val erasure = ErasureRunner.id(fragility.model.erasing)
          val byId = status.runners.map(runner => runner.runner -> runner).toMap
          assertTrue(
            idle == Status(
              Position.start,
              runnerLock = None,
              runners = List(
                Status.Runner(mentions, Position.start, oldestPending = None, Status.State.Running),
                Status.Runner(fragile, Position.start, oldestPending = None, Status.State.Running),
                Status.Runner(erasure, Position.start, oldestPending = None, Status.State.Running)
              )
            ),
            status.head == moved,
            node.isDefined,
            status.runnerLock == node,
            status.runners.map(_.runner) == List(mentions, fragile, erasure),
            byId(mentions) == Status.Runner(mentions, moved, oldestPending = None, Status.State.Running),
            byId(fragile).checkpoint == Position.start,
            waited >= settings.backoff.initial,
            byId(fragile).oldestPending == Some(waited),
            byId(fragile).state == Status.State.BackingOff(moved, classOf[IllegalStateException].getName),
            byId(erasure).state == Status.State.Running
          )
      ,
      test("a runner that can't reach the store reports that it backs off, and runs again once it resumed"):
        val down = AtomicReference(Set.empty[Outage.Read])
        val failed = classOf[IllegalStateException].getName
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          status <- Store[Task](Deliveries.model, database.factory.map(Outage(_, down)), signals = record).use: store =>
            store.runners.surround:
              for
                _ <- until("The node taking the runner lock")(recorded.map(lockTaken))
                // Not even its checkpoint, so it can't tell where it failed
                _ <- ZIO.succeed(down.set(Set(Outage.Read.Head, Outage.Read.Checkpoint)))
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
      test("a node that lost the runner lock to another reports it"):
        val thief = UUID(2, 1)
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          (stolen, status) <- (database.store(Inventory.model, signals = record), database.factory.backend).tupled
            .use: (store, other) =>
              store.runners.surround:
                for
                  _ <- until("The node taking the runner lock")(recorded.map(lockTaken))
                  node <- recorded.map(_.collectFirst { case Signal.Runner.LockTaken(node) => node })
                  // Between two of its holder's renewals
                  stolen <- node.traverse(node =>
                    other.releaseRunnerLock(node) *> Clock.instant.flatMap(
                      other.takeRunnerLock(thief, _, settings.lease)
                    )
                  )
                  _ <- until("The node losing the runner lock")(
                    recorded.map(signals => node.exists(node => signals.contains(Signal.Runner.LockLost(node))))
                  )
                  status <- store.status
                yield (stolen, status)
        yield assertTrue(stolen == Some(true), status.runnerLock.contains(thief))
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
          recorded.flatMap(_.failure) == Some(Backend.Failure(position, classOf[IllegalStateException].getName)),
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
      test("a stopped automation backs off and shows so in status, then resumes once the event succeeds"):
        val runner = RunnerId.Automation("NoticeLoans")
        def state(status: Status) = status.runners.find(_.runner == runner).map(_.state)
        for
          (record, recorded) <- Conformance.recording
          database <- MemoryDatabase.empty[Task]
          factory = database.factory
          (registered, stopped, notices, resumed) <- Store[Task](Noticing.model, factory, signals = record).use:
            store =>
              for
                registered <- store.status
                _ <- store.seed(automaton)(lend(bob, "1"), lend(bob, "2"))
                (stopped, notices) <- store.runners.surround:
                  for
                    _ <- until("NoticeLoans backing off")(store.status.map(state(_).exists(_ != Status.State.Running)))
                    stopped <- store.status
                    // Bob joins, so the notice the automation stopped at is accepted when it tries again
                    _ <- store.seed(automaton)(joined(Joined(bob)))
                    _ <- until("NoticeLoans resuming")(recorded.map(_.contains(Signal.Runner.Resumed(runner))))
                    // Both loans, the one it stopped at and the one after it
                    _ <- until("Both loans noticed")(noticesIn(factory).map(_ == 2))
                    notices <- noticesIn(factory)
                  yield (stopped, notices)
                resumed <- store.status
              yield (registered, stopped, notices, resumed)
          signals <- recorded
        yield assertTrue(
          registered.runners.filterNot(_.runner == ErasureRunner.id(Noticing.model.erasing)) == List(
            Status.Runner(runner, Position.start, oldestPending = None, Status.State.Running),
            Status.Runner(RunnerId.Automation("NoticeRareGifts"), Position.start, None, Status.State.Running)
          ),
          state(stopped) match
            case Some(Status.State.BackingOff(position, exception)) =>
              // The first loan, past the checkpoint at which the automation was registered
              position > Position.start && exception == classOf[Defect.Undropped].getName
            case _ => false
          ,
          signals.exists:
            case Signal.Runner.BackingOff(`runner`, Some(_), exception, _) =>
              exception == classOf[Defect.Undropped].getName
            case _ => false
          ,
          resumed.runners.forall(_.state == Status.State.Running),
          notices == 2
        )
      ,
      test("an automation whose command throws as it decides backs off, and every other runner goes on"):
        def state(status: Status, automation: String) =
          status.runners.find(_.runner == RunnerId.Automation(automation)).map(_.state)
        def backingOff(status: Status, automation: String) = state(status, automation).exists(_ != Status.State.Running)
        def erasure(status: Status) =
          status.runners.find(_.runner == ErasureRunner.id(Noticing.broken.erasing))
        for
          database <- MemoryDatabase.empty[Task]
          (loan, stopped) <- database
            .store(Noticing.broken)
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- store.status.map(_.head)
                stopped <- store
                  .runners((Bell = (_: BookId) => ZIO.unit))
                  .surround:
                    for
                      _ <- until("Both automations backing off")(
                        store.status.map(status => List("NoticeSnapped", "RingBroken").forall(backingOff(status, _)))
                      )
                      _ <- store.seed(automaton)(joined(Joined(alice)))
                      _ <- until("The erasure runner reaching the new head")(
                        store.status.map(status => erasure(status).exists(_.checkpoint == status.head))
                      )
                      stopped <- store.status
                    yield stopped
              yield (loan, stopped)
          exception = classOf[IllegalStateException].getName
        yield assertTrue(
          // What a command throws names no event, so the automation is shown at the checkpoint it stays at
          state(stopped, "NoticeSnapped") == Some(Status.State.BackingOff(Position.start, exception)),
          state(stopped, "RingBroken") == Some(Status.State.BackingOff(loan, exception))
        )
    )

  val ports: Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.BookId
    import io.taig.grimm.Noticing.automaton
    import io.taig.grimm.scenario.NoticingScenarios.*
    import Ports.*

    suite("Ports")(
      test(
        "a port whose handler raises makes its runner back off at the event, with the error's class, until it answers"
      ):
        for
          (record, recorded) <- Conformance.recording
          broken <- Ref.make(true)
          ring = (_: BookId) => ZIO.whenZIO(broken.get)(ZIO.fail(Broken())).unit
          database <- MemoryDatabase.empty[Task]
          (loan, stopped, resumed) <- database
            .store(ringing, signals = record)
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- store.status.map(_.head)
                (stopped, resumed) <- store
                  .runners((Bell = ring))
                  .surround:
                    for
                      _ <- until("The bell backing off")(store.status.map(state(_).exists(_ != Status.State.Running)))
                      stopped <- store.status
                      _ <- broken.set(false)
                      _ <- until("The bell catching up")(
                        store.status
                          .map(status => status.runners.find(_.runner == runner).exists(_.checkpoint == status.head))
                      )
                      resumed <- store.status
                    yield (stopped, resumed)
              yield (loan, stopped, resumed)
          signals <- recorded
        yield assertTrue(
          state(stopped) == Some(Status.State.BackingOff(loan, classOf[Broken].getName)),
          signals.exists:
            case Signal.Runner.BackingOff(`runner`, Some(at), exception, _) =>
              at == loan && exception == classOf[Broken].getName
            case _ => false
          ,
          signals.contains(Signal.Runner.Resumed(runner)),
          state(resumed) == Some(Status.State.Running)
        )
      ,
      test(
        "a slow event holds the checkpoint while later ones in the window finish, so a crash redoes only those after it"
      ):
        for
          database <- MemoryDatabase.empty[Task]
          factory = database.factory
          rung <- Ref.make(List.empty[BookId])
          // An answer that never comes, until the runners stop
          stuck <- Promise.make[Nothing, Unit]
          slow = (book: BookId) => rung.update(_ :+ book) *> stuck.await.when(book == BookId("1")).unit
          (first, held) <- Store[Task](ringing, factory, bell(concurrency = 3)).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "0"), lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              first <- loans(factory).map(_.head)
              held <- store
                .runners((Bell = slow))
                .surround:
                  for
                    _ <- until("The bell rung for every loan but the slow one")(
                      rung.get.map(books => List("0", "2", "3").forall(book => books.contains(BookId(book))))
                    )
                    _ <- until("The bell's checkpoint past the first loan")(checkpoint(factory).map(_ == Some(first)))
                    // Long enough for the window to move past the slow event, if it did
                    _ <- advance(settings.timeout)
                    held <- checkpoint(factory)
                  yield held
            yield (first, held)
          // The runners stopped while the slow event was still being handled, as a crash stops them
          _ <- rung.set(Nil)
          _ <- Store[Task](ringing, factory, bell(concurrency = 3)).use(_.settle((Bell = recording(rung))))
          again <- rung.get
        yield assertTrue(held == Some(first), again.sortBy(_.value) == List(BookId("1"), BookId("2"), BookId("3")))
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
                    status.runners
                      .find(_.runner == ErasureRunner.id(ringing.erasing))
                      .exists(_.checkpoint == status.head)) *>
                    advance(settings.timeout) *> store.status
              books <- rung.get
            yield (status, books)
        yield assertTrue(
          books.isEmpty,
          state(status) == Some(Status.State.Disabled),
          status.runners.find(_.runner == runner).map(_.checkpoint) == Some(Position.start)
        )
    )

  override val spec: Spec[TestEnvironment, Any] =
    suite("RunnerTimingTest")(runners, signals, erasure, automations, ports)
