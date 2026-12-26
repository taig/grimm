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
import io.taig.grimm.store.Backend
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
      test("a standby takes the runner lock once its holder releases it, without waiting out the lease"):
        for
          config <- TestPostgres.fresh
          factory = PostgresBackend.factory[Task](config)
          held <- Ref.make(Option.empty[(UUID, Instant)])
          taken <- Ref.make(Option.empty[(UUID, Instant)])
          refused <- Promise.make[Nothing, Unit]
          // The holder's lease outlasts every wait here, so the standby can only take the lock once it is released
          holding = Store[Task](Deliveries.model, factory, settings, takingAt(held))
          // The standby's short lease has it try every 100 ms, but the lock it takes lasts as long as the holder's: a
          // busy machine renews a short lease too late, and until it does, status rightly shows that no node holds it
          lasting = factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]): Task[A] =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration): Task[Boolean] =
                        super.takeRunnerLock(node, at, settings.lease).tap(holds => refused.succeed(()).unless(holds))
          standingBy = Store[Task](Deliveries.model, lasting, settings.copy(lease = 300.milliseconds), takingAt(taken))
          (before, stoodBy, after, lock) <- (holding, standingBy).tupled.use: (holder, standby) =>
            for
              (_, stop) <- holder.runners.allocated
              first <- holder.execute(Inventory.limitedMove)(move, author).accepted
              before <- holder.await(AllMoves, first.position)
              (stoodBy, after, lock) <- standby.runners.surround:
                for
                  // Released only once the standby was refused the lock, so it has to try again to take it
                  stoodBy <- refused.await.timeout(zio.Duration.fromScala(settings.timeout))
                  _ <- stop
                  second <- holder.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                  after <- standby.await(AllMoves, second.position)
                  lock <- standby.status.map(_.runnerLock)
                yield (stoodBy, after, lock)
            yield (before, stoodBy, after, lock)
          holder <- held.get.map(_.map(_._1))
          standby <- taken.get.map(_.map(_._1))
        yield assertTrue(
          before == Right(()),
          stoodBy.isDefined,
          after == Right(()),
          holder.isDefined,
          standby.isDefined,
          holder != standby,
          lock == standby
        )
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
