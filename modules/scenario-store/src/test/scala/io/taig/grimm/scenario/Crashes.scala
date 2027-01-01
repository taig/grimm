package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Noticing.*
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.GivingUp.tries
import io.taig.grimm.scenario.Handovers.eventually
import io.taig.grimm.scenario.Handovers.limit
import io.taig.grimm.scenario.Handovers.opened
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.scenario.Ports.*
import io.taig.grimm.scenario.SettingAside.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import zio.Promise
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
import scala.concurrent.duration.*

/** The part of the conformance suite about an event whose process died while it was handled, which counts as a failure,
  * and one that was cut off in good order, which doesn't (ADR 0070). The node's clock is the test's, which stands still
  * unless a test moves it.
  */
object Crashes:
  /** What `body` finds while `store` handles its events and never comes back from the bell of the cursed book. That is
    * all another node sees of a process that died: nothing it holds is given back.
    */
  def dying[A](store: Store[Task, ringing.type])(body: Task[A]): Task[A] =
    for
      reached <- Promise.make[Nothing, Unit]
      stuck = (book: BookId) => (reached.succeed(()) *> ZIO.never).when(book == cursed).unit
      handling <- store.settle((Bell = stuck)).fork
      _ <- reached.await
      result <- body
      _ <- handling.interrupt
    yield result

  /** The next node on the database that `factory` opens finds no failure of the cursed book's loan, and rings for it. */
  def handledAtOnce(factory: Backend.Factory[Task]): Task[TestResult] =
    for
      (record, recorded) <- Conformance.recording
      bell <- ringer()
      (open, settled) <- Store[Task](ringing, factory, signals = record).use: store =>
        (store.status.map(setAside), store.settle((Bell = bell.ring))).tupled
      rung <- bell.lately
      signals <- recorded.map(_.collect { case signal: Signal.Automation => signal })
    yield assertTrue(open.isEmpty, settled == Settled(Nil), rung == List(cursed), signals.isEmpty)

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Crashes")(
      on("an event whose process died while it was handled failed once, and is tried again after its pause"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory, pausing())).tupled.use: (dead, store) =>
          for
            bell <- ringer()
            _ <- dead.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            (settled, first, failing, later) <- dying(dead):
              for
                settled <- store.settle((Bell = bell.ring))
                first <- bell.lately
                failing <- store.status.map(setAside(_).map(event => event.failures -> event.due))
                later <- tries(bell, 1 to 3)(store.settle((Bell = bell.ring)))
              yield (settled, first, failing, later)
            open <- store.status.map(setAside)
          yield assertTrue(
            settled.failed.map(_.failures) == List(1),
            first == books("2"),
            failing == List(1 -> Instant.EPOCH.plusSeconds(1)),
            later == List(1),
            open.isEmpty
          )
      ,
      suite("An event that is cut off counts no failure, and the next node handles it at once")(
        on("as the runners stop"): factory =>
          for
            reached <- Promise.make[Nothing, Unit]
            stuck = (_: BookId) => reached.succeed(()) *> ZIO.never
            _ <- Store[Task](ringing, factory).use: store =>
              store.seed(automaton)(lend(alice, "1")) *> store.runners((Bell = stuck)).surround(reached.await)
            result <- handledAtOnce(factory)
          yield result,
        on("as settling is interrupted"): factory =>
          Store[Task](ringing, factory).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              _ <- dying(store)(ZIO.unit)
              result <- handledAtOnce(factory)
            yield result
        ,
        on("as the runners stop although its port can't be cut off, which they don't wait for"): factory =>
          for
            reached <- Promise.make[Nothing, Unit]
            answer <- Promise.make[Nothing, Unit]
            stubborn = (_: BookId) => (reached.succeed(()) *> answer.await).uninterruptible
            result <- Store[Task](ringing, factory).use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                running <- opened(store.runners((Bell = stubborn)))
                closing <- reached.await *> running.close.fork
                _ <- eventually(closing.poll.map(_.isDefined))
                result <- handledAtOnce(factory)
                _ <- answer.succeed(())
              yield result
          yield result
      ),
      on("an event that failed before keeps the failures it had once another try is cut off, and is due at once"):
        factory =>
          for
            bell <- ringer(cursed)
            _ <- Store[Task](ringing, factory, pausing()).use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                _ <- store.settle((Bell = bell.ring))
                _ <- advance(1.second) *> dying(store)(ZIO.unit)
              yield ()
            _ <- bell.lately
            (open, rung, failures) <- Store[Task](ringing, factory, pausing()).use: store =>
              for
                open <- store.status.map(setAside(_).map(event => event.failures -> event.due))
                _ <- store.settle((Bell = bell.ring))
                rung <- bell.lately
                failures <- store.status.map(setAside(_).map(_.failures))
              yield (open, rung, failures)
          yield assertTrue(
            open == List(1 -> Instant.EPOCH.plusSeconds(1)),
            rung == List(cursed),
            failures == List(2)
          )
    ) @@ TestAspect.timeout(limit)
