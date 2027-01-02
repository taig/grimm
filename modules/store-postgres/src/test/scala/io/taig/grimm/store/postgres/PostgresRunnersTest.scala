package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Move
import io.taig.grimm.Noticing
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.scenario.Conformance
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Deliveries.*
import io.taig.grimm.scenario.Deploys
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Handovers
import io.taig.grimm.scenario.Hearing
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.NoticingScenarios
import io.taig.grimm.scenario.Ports
import io.taig.grimm.scenario.RunnerLocks
import io.taig.grimm.scenario.RunnerLocks.named
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import skunk.Session
import skunk.codec.all.text
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.DurationInt

/** A store's runners over Postgres on the live clock, end to end: they catch a read model up, and their lock goes over
  * from a node that is cut off. When they run is tested on the in-memory store under a test clock, which a database's
  * I/O would race (ADR 0030). Tagged `postgres`, so a run without Docker can leave it out.
  */
object PostgresRunnersTest extends ZIOSpecDefault:
  /** Waits look every few milliseconds, so they end as soon as a runner gets there, and a standby soon asks again. */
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
      test(
        "Postgres takes a node for gone that didn't acknowledge for half a minute what it was sent, or that it is there"
      ):
        // Only a machine that vanishes shows what this leads to, and that takes as long
        for
          config <- TestPostgres.fresh
          id <- Random.nextUUID
          settings = (session: Session[Task]) =>
            session
              .execute(sql"SELECT name, setting FROM pg_settings WHERE name LIKE 'tcp%'".query(text *: text))
              .map(_.toMap)
          ofNode <- NodeConnection[Task](config, id)(_ => ZIO.unit).use(_.ask(link => settings(link.session)))
          // One that goes back to the pool is reset
          ofPool <- PostgresBackend.pool[Task](config, size = 1).use(_.use(settings).replicateZIO(2))
          expected = Map(
            "tcp_keepalives_idle" -> "15",
            "tcp_keepalives_interval" -> "5",
            "tcp_keepalives_count" -> "3",
            "tcp_user_timeout" -> "30000"
          )
        yield assertTrue(ofNode == expected, ofPool == List(expected, expected))
      ,
      test("a node stops within seconds although its database doesn't answer anymore, and leaves nothing behind"):
        // Failing over and over, it always has something to ask the database
        val pauses = Store.Settings.Doubling(initial = 10.milliseconds, limit = 10.milliseconds)
        val restless = Store.Settings(automations = Map("RingLoans" -> Store.Settings.Automation(pauses = pauses)))
        ZIO.scoped:
          for
            container <- TestPostgres.alone
            config = TestPostgres.config(container)
            factory = PostgresBackend.factory[Task](config)
            rung <- Ref.make(0)
            failing = (_: BookId) => rung.update(_ + 1) *> ZIO.fail(Ports.Broken())
            store <- Handovers.opened(Store[Task](Ports.ringing, factory, restless))
            _ <- store.store.seed(Noticing.automaton)(NoticingScenarios.lend(NoticingScenarios.alice, "1"))
            running <- Handovers.opened(store.store.runners((Bell = failing)))
            _ <- Handovers.eventually(rung.get.map(_ > 3))
            (stopping, _) <- TestPostgres
              .silenced(container)(Handovers.meanwhile *> running.close *> store.close)
              .timed
            _ <- Handovers.eventually(TestPostgres.connections(container).map(_ == 0))
            answered <- Ref.make(List.empty[BookId])
            // The first time may only count a crash, as the node couldn't take back what it had begun
            _ <- Store[Task](Ports.ringing, factory, restless).use: store =>
              (store.settle((Bell = Ports.recording(answered))) *> ZIO.sleep(50.milliseconds)).repeatN(1)
            answered <- answered.get
          yield assertTrue(stopping < 8.seconds, answered == List(BookId("1")))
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
      ,
      test("an append by one store wakes the runners of another one, and so does one made while that one was cut off"):
        for
          config <- TestPostgres.fresh
          factory = PostgresBackend.factory[Task](config)
          (record, recorded) <- Conformance.recording
          asks <- Ref.make(0)
          reconnect <- Promise.make[Nothing, Unit]
          cutOff = Deploys.withNodes(factory): node =>
            new Forwarding.Node(node):
              override def runnerLock(tenure: TenureNumber) =
                Resource.eval(asks.getAndUpdate(_ + 1).flatMap(ask => reconnect.await.when(ask == 1))) *>
                  node.runnerLock(tenure)
          resting = Store[Task](Deliveries.model, cutOff, settings, record)
          (woken, missed) <- (resting, Store[Task](Deliveries.model, factory, settings)).tupled.use: (resting, other) =>
            resting.runners.surround:
              for
                _ <- Handovers.eventually(recorded.map(RunnerLocks.taken(_).nonEmpty))
                // They took their first look by then, and the next one without an append is an hour away
                _ <- Handovers.meanwhile
                first <- other.execute(Inventory.limitedMove)(move, author).accepted
                woken <- other.await(AllMoves, first.position)
                _ <- PostgresBackendTest.terminate(config)(
                  PostgresBackend.Lock.Runners,
                  PostgresBackend.inTenure(config.schema, TenureNumber(1))
                )
                _ <- Handovers.eventually(asks.get.map(_ > 1))
                second <- other.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                _ <- reconnect.succeed(())
                missed <- other.await(AllMoves, second.position)
              yield (woken, missed)
        yield assertTrue(woken == Right(()), missed == Right(()))
      ,
      test("a follower at rest reads what another node appends, and what it did while the follower was cut off"):
        for
          config <- TestPostgres.fresh
          asks <- Ref.make(0)
          reconnect <- Promise.make[Nothing, Unit]
          read <- Ref.make(List.empty[Position])
          tenure = TenureNumber(1)
          reading = (count: Int) => Handovers.eventually(read.get.map(_.sizeIs == count))
          append = (backend: Backend[Task], id: Long) =>
            backend.appending(_.insert(NonEmptyList.of(Conformance.event(id, "A")), condition = None))
          _ <- (
            PostgresBackend.factory[Task](config).backend.mproduct(_.named("ada")),
            PostgresBackend.factory[Task](config).backend
          ).tupled.use: (opened, other) =>
            val (backend, node) = opened
            val cutOff = new Forwarding.Node(node):
              override val appended =
                Stream.exec(
                  asks.getAndUpdate(_ + 1).flatMap(ask => reconnect.await.when(ask == 1)).unit
                ) ++ node.appended
            val following =
              Runners
                .follow(backend, cutOff, Query.All, Position.start)
                .evalMap(event => read.update(_ :+ event.position))
            // Only so that its connection can be told apart
            node.occupy(tenure) *> following.compile.drain.fork.flatMap: following =>
              for
                _ <- append(other, 1) *> reading(1) *> Handovers.meanwhile
                _ <- append(other, 2) *> reading(2)
                _ <- PostgresBackendTest.terminate(config)(
                  PostgresBackend.Lock.Occupancy,
                  PostgresBackend.inTenure(config.schema, tenure)
                )
                _ <- Handovers.eventually(asks.get.map(_ > 1))
                _ <- append(other, 3)
                _ <- reconnect.succeed(())
                _ <- reading(3)
                _ <- following.interrupt
              yield ()
          read <- read.get
        yield assertTrue(read == List(Position(1), Position(2), Position(3)))
      ,
      test("an append isn't told to the nodes of another store, however much alike the names of the two schemas are"):
        for
          config <- TestPostgres.fresh
          // As long as a schema's name may be, and quoted wherever it is used
          schema = (config.schema + "-Of-The-City-Library").padTo(62, 'x')
          opened = List("a", "b").map(last =>
            PostgresBackend.factory[Task](config.copy(schema = schema + last)).backend
          )
          (before, after) <- opened
            .traverse(_.mproduct(_.named("ada")))
            .use:
              case List((backend, node), (other, neighbor)) =>
                for
                  told <- Hearing.told(backend, node)
                  neighborTold <- Hearing.told(other, neighbor)
                  _ <- Handovers.eventually(neighborTold.heads.map(_.nonEmpty))
                  before <- neighborTold.heads
                  _ <- backend.appending(_.insert(NonEmptyList.of(Conformance.event(1, "A")), condition = None))
                  _ <- Handovers.eventually(told.heads.map(_.lastOption.contains(Position(1))))
                  _ <- Handovers.meanwhile
                  after <- neighborTold.heads
                  _ <- told.telling.interrupt *> neighborTold.telling.interrupt
                yield (before, after)
              case _ => ZIO.fail(IllegalStateException("There are two stores"))
        yield assertTrue(before == List(Position.start), after == before)
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock @@ TestAspect.timeout(Handovers.limit)
