package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Fixture.given
import io.taig.grimm.Noticing
import io.taig.grimm.Noticing.*
import io.taig.grimm.automation
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.scenario.Ports.*
import io.taig.grimm.scenario.SettingAside.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import scala.concurrent.duration.*

/** The part of the conformance suite about an automation that declares for how long it tries an event, and gives up one
  * that still fails then (ADR 0065). The node's clock is the test's, which stands still unless a test moves it.
  */
object GivingUp:
  /** The bell, whose automation gives a loan up that still fails ten seconds after it first rang for it. */
  val patient =
    EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringLoans.givesUp(after = 10.seconds))

  /** The bell, whose automation gives a loan up as soon as it fails. */
  val hasty =
    EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringLoans.givesUp(after = Duration.Zero))

  /** Notices of a loan, which are given up ten seconds after the first of them was refused. */
  val noticing = EventModel("Noticing")(
    events,
    EmptyTuple,
    Noticing.noticing,
    EmptyTuple,
    automation("NoticeLoans")
      .triggeredBy(borrowed)
      .issues(Noticing.noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
      .drops(AlreadyNoticed)
      .givesUp(after = 10.seconds)
      .metadata(_ => automaton)
  )

  /** At which of the `seconds`, each a second after the one before, `bell` was asked to ring, as `settle` ran at it. */
  def tries(bell: Ringer, seconds: Range)(settle: Task[Any]): Task[List[Int]] =
    seconds.toList
      .traverse(second => advance(1.second) *> settle *> bell.lately.map(_.as(second)))
      .map(_.flatten)

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Giving up")(
      on("an event that keeps failing is tried until the time is over, and then given up, with nothing left open"):
        factory =>
          Store[Task](patient, factory, pausing()).use: store =>
            for
              bell <- ringer(cursed)
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
              _ <- store.settle((Bell = bell.ring))
              first <- bell.lately
              before <- tries(bell, 1 to 9)(store.settle((Bell = bell.ring)))
              failing <- store.status.map(setAside(_).map(event => event.failure.times -> event.due))
              after <- tries(bell, 10 to 30)(store.settle((Bell = bell.ring)))
              open <- store.status.map(setAside)
            yield assertTrue(
              first == books("1", "2"),
              before == List(1, 3, 7),
              // The next pause would be four seconds long, but the time is over after three
              failing == List(4 -> Instant.EPOCH.plusSeconds(10)),
              after == List(10),
              open.isEmpty
            )
      ,
      on("a signal names the automation, the event's position, how often it failed and the class of the last error"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            bell <- ringer(cursed)
            settled <- Store[Task](patient, factory, pausing(), record).use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                _ <- store.settle((Bell = bell.ring))
                _ <- advance(1.second) *> store.settle((Bell = bell.ring))
                settled <- advance(9.seconds) *> store.settle((Bell = bell.ring))
              yield settled
            signals <- recorded.map(_.collect { case signal: Signal.Automation => signal })
            loan <- loans(factory).map(_.head)
            broken = classOf[Broken].getName
          yield assertTrue(
            signals == List(
              Signal.Automation.SetAside("RingLoans", loan, failures = 1, broken, retryIn = 1.second),
              Signal.Automation.SetAside("RingLoans", loan, failures = 2, broken, retryIn = 2.seconds),
              Signal.Automation.GivenUp("RingLoans", loan, failures = 3, broken)
            ),
            // It failed this time as well, so settling says so
            settled.failed.map(failed => failed.tried.position -> failed.failures) == List(loan -> 3)
          )
      ,
      on("no signal reports that an event was given up which another node handled meanwhile"): factory =>
        for
          (record, recorded) <- Conformance.recording
          reached <- Promise.make[Nothing, Unit]
          handled <- Promise.make[Nothing, Unit]
          bell <- ringer()
          rung <- (Store[Task](patient, factory, pausing(), record), Store[Task](patient, factory, pausing())).tupled
            .use: (store, other) =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                slow = (_: BookId) => reached.succeed(()) *> handled.await *> ZIO.fail(Broken())
                failing <- store.settle((Bell = slow)).fork
                _ <- reached.await *> advance(10.seconds)
                // To the other node it crashed, which that counts at first
                _ <- other.settle((Bell = bell.ring)) *> other.settle((Bell = bell.ring))
                rung <- bell.lately
                _ <- handled.succeed(()) *> failing.join
              yield rung
          signals <- recorded.map(_.collect { case signal: Signal.Automation => signal })
        yield assertTrue(rung == List(cursed), signals.isEmpty),
      on("the time counts from the first attempt, however often the store was opened again since"): factory =>
        for
          bell <- ringer(cursed)
          settled = Store[Task](patient, factory, pausing()).use: store =>
            store.settle((Bell = bell.ring)) *> store.status.map(setAside(_).map(_.failure.times))
          _ <- Store[Task](patient, factory).use(_.seed(automaton)(lend(alice, "1")))
          first <- settled
          within <- advance(6.seconds) *> settled
          early <- bell.lately
          over <- advance(4.seconds) *> settled
          last <- bell.lately
          after <- advance(1.hour) *> settled
          nothing <- bell.lately
        yield assertTrue(
          first == List(1),
          within == List(2),
          early == List(cursed, cursed),
          over.isEmpty,
          last == List(cursed),
          after.isEmpty,
          nothing.isEmpty
        ),
      on("an event that was appended long before its first attempt gets the whole time"): factory =>
        Store[Task](patient, factory, pausing()).use: store =>
          for
            bell <- ringer(cursed)
            _ <- store.seed(automaton)(lend(alice, "1"))
            _ <- advance(365.days) *> store.settle((Bell = bell.ring))
            first <- bell.lately
            after <- tries(bell, 1 to 30)(store.settle((Bell = bell.ring)))
          yield assertTrue(first == List(cursed), after == List(1, 3, 7, 10)),
      on("an event is tried at least once, however short the time is and however long ago it was appended"): factory =>
        Store[Task](hasty, factory, pausing()).use: store =>
          for
            bell <- ringer(cursed)
            _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            _ <- advance(365.days) *> store.settle((Bell = bell.ring))
            first <- bell.lately
            open <- store.status.map(setAside)
            _ <- advance(1.hour) *> store.settle((Bell = bell.ring))
            after <- bell.lately
          yield assertTrue(first == books("1", "2"), open.isEmpty, after.isEmpty),
      on("an automation that declares no time keeps trying"): factory =>
        Store[Task](Ports.ringing, factory, pausing()).use: store =>
          for
            bell <- ringer(cursed)
            _ <- store.seed(automaton)(lend(alice, "1"))
            _ <- List.range(0, 50).traverse(_ => store.settle((Bell = bell.ring)) *> advance(365.days))
            rung <- bell.lately
            failures <- store.status.map(setAside(_).map(_.failure.times))
          yield assertTrue(rung.size == 50, failures == List(50)),
      on(
        "whichever time a node declares applies to what is set aside already, and nodes that differ in it share a store"
      ): factory =>
        val settings = pausing().copy(handover = Duration.Zero)
        (Store[Task](patient, factory, settings), Store[Task](Ports.ringing, factory, settings)).tupled.use:
          (patient, tireless) =>
            for
              bell <- ringer(cursed)
              _ <- patient.seed(automaton)(lend(alice, "1"))
              _ <- patient.settle((Bell = bell.ring))
              _ <- advance(1.hour) *> tireless.settle((Bell = bell.ring))
              kept <- tireless.status.map(setAside(_).map(_.failure.times))
              _ <- advance(1.hour) *> patient.settle((Bell = bell.ring))
              open <- tireless.status.map(setAside)
              // Neither took the store over from the other, so both still write to it
              _ <- List(patient.seed(automaton)(lend(alice, "2")), tireless.seed(automaton)(lend(alice, "3"))).sequence_
              _ <- bell.lately *> tireless.settle((Bell = bell.ring))
              rung <- bell.lately
            yield assertTrue(kept == List(2), open.isEmpty, rung == books("2", "3"))
      ,
      on("a store that fails as an event is given up loses neither the event nor the signal"): factory =>
        for
          (record, recorded) <- Conformance.recording
          down <- Ref.make(true)
          bell <- ringer(cursed)
          failing = factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction: transaction =>
                  body:
                    new Forwarding.Transaction(transaction):
                      override def swapEntry(runner: RunnerId, from: Backend.Entry, next: Option[Backend.Entry]) =
                        Outages.unless(down.get)(transaction.swapEntry(runner, from, next))
          outcome <- Store[Task](hasty, failing, pausing(), record).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              failed <- store.settle((Bell = bell.ring)).exit
              _ <- down.set(false) *> store.settle((Bell = bell.ring))
              open <- store.status.map(setAside)
            yield (failed.isFailure, open)
          rung <- bell.lately
          signals <- recorded.map(_.collect { case signal: Signal.Automation => signal })
          loan <- loans(factory).map(_.head)
        yield assertTrue(
          outcome == (true, Nil),
          rung == List(cursed, cursed),
          // Nothing of the first failure was written, so it isn't counted
          signals == List(Signal.Automation.GivenUp("RingLoans", loan, failures = 1, classOf[Broken].getName))
        ),
      on("an event whose command keeps being rejected is given up as well"): factory =>
        Store[Task](noticing, factory).use: store =>
          for
            // Bob never joined, so every notice of his loan is refused
            _ <- store.seed(automaton)(lend(bob, "1"))
            first <- store.settle
            failing <- store.status.map(setAside(_).map(_.failure.times))
            last <- advance(10.seconds) *> store.settle
            open <- store.status.map(setAside)
            after <- advance(1.hour) *> store.settle
          yield assertTrue(
            classes(first) == List("Undropped"),
            failing == List(1),
            classes(last) == List("Undropped"),
            open.isEmpty,
            after == Settled(Nil)
          ),
      on("an attempt that was cut off isn't counted, so the time counts from the next one"): factory =>
        Store[Task](patient, factory, pausing()).use: store =>
          for
            reached <- Promise.make[Nothing, Unit]
            bell <- ringer(cursed)
            _ <- store.seed(automaton)(lend(alice, "1"))
            cut <- store.settle((Bell = (_: BookId) => reached.succeed(()) *> ZIO.never)).fork
            _ <- reached.await *> cut.interrupt
            _ <- advance(365.days) *> store.settle((Bell = bell.ring))
            first <- bell.lately
            after <- tries(bell, 1 to 30)(store.settle((Bell = bell.ring)))
          yield assertTrue(first == List(cursed), after == List(1, 3, 7, 10))
    )
