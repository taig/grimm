package io.taig.grimm.store.postgres

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Move
import io.taig.grimm.scenario.Conformance
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Deliveries.*
import io.taig.grimm.scenario.Deploys
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Handovers
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.RunnerLocks
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import zio.*
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.DurationInt

/** A store's runners over Postgres on the live clock, end to end: they catch a read model up, and their lock goes over
  * from a node that is cut off. When they run is tested on the in-memory store under a test clock, which a database's
  * I/O would race (ADR 0030). Tagged `postgres`, so a run without Docker can leave it out.
  */
object PostgresRunnersTest extends ZIOSpecDefault:
  /** Polling every few milliseconds, so a wait ends as soon as a runner gets there, and a standby soon asks again. */
  val settings: Store.Settings = Store.Settings(poll = 10.milliseconds, standby = 100.milliseconds)

  val move: Move = Move(BookId("1"), front, back)

  override val spec: Spec[TestEnvironment, Any] =
    suite("PostgresRunners")(
      test("a node's runners catch an async read model up, and a wait for them ends"):
        TestPostgres.fresh.flatMap: config =>
          Store[Task](Deliveries.model, PostgresBackend.factory[Task](config), settings).use: store =>
            store.runners.surround:
              for
                moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                waited <- store.await(Mentions, moved.position)
                atFront <- store.get(Mentions, front)
              yield assertTrue(waited == Right(()), atFront == 1)
      ,
      test("the runner lock goes over as its holder's connection is cut, which runs the runners again once it has it"):
        for
          config <- TestPostgres.fresh
          factory = PostgresBackend.factory[Task](config)
          (recordCut, recordedCut) <- Conformance.recording
          (recordOther, recordedOther) <- Conformance.recording
          ofRunners = recordedCut.map(_.collect { case signal: Signal.Runner => signal })
          asks <- Ref.make(0)
          freed <- Promise.make[Nothing, Unit]
          // It would ask for the lock again right away, and may get it before the other node asks
          slow = Deploys.withNodes(factory): node =>
            new Forwarding.Node(node):
              override def runnerLock(tenure: TenureNumber) =
                Resource.eval(asks.getAndUpdate(_ + 1).flatMap(ask => freed.await.when(ask == 1))) *>
                  node.runnerLock(tenure)
          cut = Store[Task](Deliveries.model, slow, settings, recordCut)
          other = Store[Task](Deliveries.model, factory, settings, recordOther)
          (shown, during, after, shownAfter) <- (cut, other).tupled.use: (cut, other) =>
            cut.runners.surround:
              for
                _ <- Handovers.eventually(recordedCut.map(RunnerLocks.taken(_).nonEmpty))
                otherRunning <- Handovers.opened(other.runners)
                _ <- PostgresBackendTest.terminate(config)(
                  PostgresBackend.Lock.Runners,
                  PostgresBackend.inTenure(config.schema, TenureNumber(1))
                )
                _ <- Handovers.eventually(recordedOther.map(RunnerLocks.taken(_).nonEmpty))
                _ <- Handovers.eventually(ofRunners.map(_.sizeIs == 2))
                shown <- cut.status.map(_.runnerLock)
                first <- other.execute(Inventory.limitedMove)(move, author).accepted
                during <- other.await(AllMoves, first.position)
                _ <- freed.succeed(()) *> otherRunning.close
                second <- other.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                after <- cut.await(AllMoves, second.position)
                shownAfter <- other.status.map(_.runnerLock)
              yield (shown, during, after, shownAfter)
          cutNode <- recordedCut.map(RunnerLocks.taken(_).headOption).someOrFail(IllegalStateException("Never taken"))
          otherNodes <- recordedOther.map(RunnerLocks.taken)
          signals <- ofRunners
        yield assertTrue(
          shown == otherNodes.headOption,
          during == Right(()),
          after == Right(()),
          shownAfter == Some(cutNode),
          otherNodes.size == 1,
          signals == List(
            Signal.Runner.LockTaken(cutNode),
            Signal.Runner.LockLost(cutNode),
            Signal.Runner.LockTaken(cutNode)
          )
        )
      ,
      test("a node whose connection is cut occupies its tenure again once it asks for the runner lock"):
        for
          config <- TestPostgres.fresh
          factory = PostgresBackend.factory[Task](config)
          name = PostgresBackend.inTenure(config.schema, TenureNumber(1))
          occupied = factory.backend.use(_.occupied(TenureNumber(1)))
          (before, lost, again) <- Store[Task](Deliveries.model, factory, settings).use: store =>
            for
              before <- occupied
              _ <- PostgresBackendTest.terminate(config)(PostgresBackend.Lock.Occupancy, name)
              lost <- occupied
              _ <- store.runners.surround(Handovers.eventually(occupied))
              again <- occupied
            yield (before, lost, again)
          closed <- occupied
        yield assertTrue(before, !lost, again, !closed)
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock @@ TestAspect.timeout(Handovers.limit)
