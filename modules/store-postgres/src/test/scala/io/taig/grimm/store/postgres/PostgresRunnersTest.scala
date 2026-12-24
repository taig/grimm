package io.taig.grimm.store.postgres

import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Move
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Conformance.takingAt
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Deliveries.*
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.store.Store
import zio.*
import zio.interop.catz.*
import zio.test.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

/** A store's runners over Postgres on the live clock, end to end: they catch a read model up, and their lock changes
  * hands. When they run is tested on the in-memory store under a test clock, which a database's I/O would race (ADR
  * 0030). Tagged `postgres`, so a run without Docker can leave it out.
  */
object PostgresRunnersTest extends ZIOSpecDefault:
  /** Polling every few milliseconds, so a wait ends as soon as a runner gets there. */
  val settings: Store.Settings = Store.Settings(poll = 10.milliseconds)

  val move: Move = Move(BookId("1"), front, back)

  override def spec: Spec[TestEnvironment, Any] =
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
      test("a standby takes the runner lock once its holder releases it, without waiting out the lease"):
        for
          config <- TestPostgres.fresh
          factory = PostgresBackend.factory[Task](config)
          held <- Ref.make(Option.empty[(UUID, Instant)])
          taken <- Ref.make(Option.empty[(UUID, Instant)])
          refused <- Promise.make[Nothing, Unit]
          // The standby's short lease has it try every 100 ms, but it takes the lock for as long as the holder does: a
          // lock it had to renew within 300 ms would expire whenever the machine pauses for longer, and its status
          // would then name no holder
          trying = factory.map: backend =>
            new Forwarding(backend):
              override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration): Task[Boolean] =
                super.takeRunnerLock(node, at, settings.lease).tap(free => refused.succeed(()).unless(free))
          // The holder's lease outlasts every wait here, so the standby can only take the lock once it is released
          holding = Store[Task](Deliveries.model, factory, settings, takingAt(held))
          standingBy = Store[Task](Deliveries.model, trying, settings.copy(lease = 300.milliseconds), takingAt(taken))
          (before, after, lock) <- (holding, standingBy).tupled.use: (holder, standby) =>
            for
              (_, stop) <- holder.runners.allocated
              first <- holder.execute(Inventory.limitedMove)(move, author).accepted
              before <- holder.await(AllMoves, first.position)
              (after, lock) <- standby.runners.surround:
                for
                  // Released only once the standby was refused the lock, so it has to try again to take it
                  _ <- refused.await.timeoutFail(IllegalStateException("The standby was never refused the lock"))(
                    zio.Duration.fromScala(settings.timeout)
                  )
                  _ <- stop
                  second <- holder.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                  after <- standby.await(AllMoves, second.position)
                  lock <- standby.status.map(_.runnerLock)
                yield (after, lock)
            yield (before, after, lock)
          holder <- held.get.map(_.map(_._1))
          standby <- taken.get.map(_.map(_._1))
        yield assertTrue(
          before == Right(()),
          after == Right(()),
          holder.isDefined,
          standby.isDefined,
          holder != standby,
          lock == standby
        )
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
