package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Noticing.*
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction
import io.taig.grimm.scenario.Automations.noticesIn
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.scenario.Ports.*
import io.taig.grimm.scenario.SettingAside.advance
import io.taig.grimm.scenario.SettingAside.books
import io.taig.grimm.scenario.SettingAside.setAside
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import zio.Clock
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

/** The part of the conformance suite about a port that asks to be left alone (ADR 0069): that it is, for how long, and
  * what of that outlives a store. The node's clock is the test's, which stands still unless a test moves it.
  */
object Pauses:
  /** A bell that is answered by then as `answers` says, and records each call in `rung`. */
  final class Desk(rung: Ref[List[BookId]], answers: Ref[BookId => Task[Unit]]):
    val ring: BookId => Task[Unit] = book => rung.update(_ :+ book) *> answers.get.flatMap(_(book))

    /** Answers each call as `answer` does from now on. */
    def answering(answer: BookId => Task[Unit]): Task[Unit] = answers.set(answer)

    /** Asks to be left alone at each call from now on, `until` a time, if one is given. */
    def refusing(until: Option[Instant] = None): Task[Unit] = answering(_ => ZIO.fail(Port.NotNow(until)))

    /** Answers each call from now on. */
    val open: Task[Unit] = answering(_ => ZIO.unit)

    /** The books it was asked to ring for since this was asked last. */
    val lately: Task[List[BookId]] = rung.getAndSet(Nil)

  val staffed: Task[Desk] =
    (Ref.make(List.empty[BookId]), Ref.make[BookId => Task[Unit]](_ => ZIO.unit)).mapN(Desk(_, _))

  /** The time `duration` from now. */
  def in(duration: FiniteDuration): Task[Instant] = Clock.instant.map(_.plusNanos(duration.toNanos))

  /** The time `duration` after the test began, as its clock starts there. */
  def after(duration: FiniteDuration): Instant = Instant.EPOCH.plusNanos(duration.toNanos)

  def paused(until: Instant): Settled = Settled(failed = Nil, paused = List(Settled.Paused(runner, until)))

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Pauses")(
      on(
        "a port that asks to be left alone until a time is called for no event before it, and for each one from then on"
      ): factory =>
        Store[Task](ringing, factory).use: store =>
          for
            desk <- staffed
            // The first one fails, so it is due again after a second
            _ <- desk.answering(_ => ZIO.fail(Broken()))
            _ <- store.seed(automaton)(lend(alice, "1"))
            _ <- store.settle((Bell = desk.ring))
            _ <- desk.refusing(Some(after(10.seconds)))
            _ <- store.seed(automaton)(lend(alice, "2"), lend(alice, "3"))
            _ <- desk.lately *> store.settle((Bell = desk.ring))
            refused <- desk.lately
            _ <- desk.open
            meanwhile <- List
              .range(1, 10)
              .traverse: second =>
                advance(1.second) *> store.seed(automaton)(lend(alice, s"new $second")) *>
                  store.settle((Bell = desk.ring)) *> desk.lately
            _ <- advance(1.second)
            _ <- store.settle((Bell = desk.ring))
            then_ <- desk.lately
          yield assertTrue(
            refused == books("2"),
            meanwhile.flatten.isEmpty,
            then_.toSet == (books("1", "2", "3") ++ List.range(1, 10).map(second => BookId(s"new $second"))).toSet,
            then_.size == 12
          ),
      on("without a time, the pauses double up to half an hour, and start over after an answer"): factory =>
        Store[Task](ringing, factory).use: store =>
          // Settles at each minute of `minutes`, and says at which of them the bell was asked to ring
          def rungAt(desk: Desk, minutes: Range): Task[List[Int]] =
            minutes.toList
              .traverse: minute =>
                store.settle((Bell = desk.ring)) *> desk.lately.map(_.as(minute)) <* advance(1.minute)
              .map(_.flatten)
          for
            desk <- staffed
            _ <- desk.refusing()
            _ <- store.seed(automaton)(lend(alice, "1"))
            refused <- rungAt(desk, 0 until 130)
            _ <- desk.open
            answered <- rungAt(desk, 130 until 160)
            _ <- desk.refusing()
            _ <- store.seed(automaton)(lend(alice, "2"))
            anew <- rungAt(desk, 160 until 168)
          yield assertTrue(
            refused == List(0, 1, 3, 7, 15, 31, 61, 91, 121),
            answered == List(151),
            anew == List(160, 161, 163, 167)
          )
      ,
      on("a time that is over already is as good as none, and one that no store holds as good as the last one"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            for
              desk <- staffed
              _ <- advance(1.hour)
              _ <- desk.refusing(Some(after(1.hour)))
              _ <- store.seed(automaton)(lend(alice, "1"))
              past <- store.settle((Bell = desk.ring))
              _ <- advance(1.minute)
              _ <- desk.refusing(Some(Instant.MAX))
              ever <- store.settle((Bell = desk.ring))
              state <- store.status.map(state)
            yield assertTrue(
              past == paused(after(61.minutes)),
              ever == paused(Instant.parse("9999-12-31T23:59:59.999999Z")),
              state == Some(Status.State.Paused(Instant.parse("9999-12-31T23:59:59.999999Z")))
            )
      ,
      on("several calls that are refused at once lengthen the pause once"): factory =>
        Store[Task](ringing, factory, bell(concurrency = 3)).use: store =>
          for
            desk <- staffed
            _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"), lend(alice, "4"))
            refusing = gathering(3).flatMap(together => desk.answering(_ => together *> ZIO.fail(Port.NotNow())))
            settled <- List(1.minute, 2.minutes, 4.minutes).traverse: pause =>
              refusing *> store.settle((Bell = desk.ring)) <* advance(pause)
            rung <- desk.lately
          yield assertTrue(
            settled == List(paused(after(1.minute)), paused(after(3.minutes)), paused(after(7.minutes))),
            rung.size == 9
          ),
      on("of several times that are named at once, the latest counts"): factory =>
        Store[Task](ringing, factory, bell(concurrency = 4)).use: store =>
          for
            desk <- staffed
            _ <- store.seed(automaton)(lend(alice, "10"), lend(alice, "30"), lend(alice, "20"), lend(alice, "none"))
            together <- gathering(4)
            _ <- desk.answering: book =>
              together *>
                ZIO.fail(Port.NotNow(book.value.toIntOption.map(minutes => after(minutes.minutes))))
            settled <- store.settle((Bell = desk.ring))
            _ <- desk.lately *> desk.open *> advance(30.minutes - 1.milli)
            early <- store.settle((Bell = desk.ring))
            _ <- advance(1.milli)
            due <- store.settle((Bell = desk.ring))
            rung <- desk.lately
          yield assertTrue(
            settled == paused(after(30.minutes)),
            early == settled,
            due == Settled(Nil),
            rung.toSet == books("10", "20", "30", "none").toSet
          ),
      on("an answer to a call that was made before the pause doesn't end it"): factory =>
        Store[Task](ringing, factory, bell(concurrency = 2)).use: store =>
          val until = after(5.minutes)
          for
            desk <- staffed
            answered <- Promise.make[Nothing, Unit]
            _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            _ <- gathering(2).flatMap(together => desk.answering(_ => together *> ZIO.fail(Port.NotNow())))
            _ <- store.settle((Bell = desk.ring))
            // Both are called again once that pause is over, which the port didn't end yet
            _ <- advance(1.minute)
            together <- gathering(2)
            _ <- desk.answering:
              case BookId("1") => together *> ZIO.fail(Port.NotNow(Some(until)))
              case _           =>
                together *> store.status.map(state).repeatUntil(_.contains(Status.State.Paused(until))) *> answered
                  .succeed(())
                  .unit
            settled <- store.settle((Bell = desk.ring))
            late <- answered.isDone
            status <- store.status
            // Nor does it start the pauses over
            _ <- desk.refusing() *> advance(4.minutes)
            next <- store.settle((Bell = desk.ring))
          yield assertTrue(
            late,
            settled == paused(until),
            state(status) == Some(Status.State.Paused(until)),
            next == paused(after(9.minutes))
          )
      ,
      on("a call that an event was started for before the pause, but that wasn't made yet, isn't made"): factory =>
        for
          // Once the pause is reported, whoever waits for it goes on
          began <- Promise.make[Nothing, Unit]
          reads <- Ref.make(0)
          // The decision model of the second event is only read then
          reading = factory.map: backend =>
            new Forwarding(backend):
              override def read(query: Query, after: Position, upTo: Position) = query match
                case Query.All => backend.read(query, after, upTo)
                case _         =>
                  fs2.Stream.exec(reads.updateAndGet(_ + 1).flatMap(read => began.await.when(read == 2)).unit) ++
                    backend.read(query, after, upTo)
          signals = (signal: Signal) =>
            signal match
              case _: Signal.Runner.Paused => began.succeed(()).unit
              case _                       => ZIO.unit
          settings = Store.Settings(automations = Map("RingUnnoticed" -> Store.Settings.Automation(concurrency = 2)))
          outcome <- Store[Task](unnoticed, reading, settings, signals).use: store =>
            for
              desk <- staffed
              _ <- desk.refusing()
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
              settled <- store.settle((Bell = desk.ring))
              rung <- desk.lately
              _ <- desk.open *> advance(1.minute)
              after <- store.settle((Bell = desk.ring))
              later <- desk.lately
              notices <- noticesIn(factory)
            yield (settled.paused.map(_.until), rung.size, after, later.toSet, notices)
        yield assertTrue(outcome == (List(after(1.minute)), 1, Settled(Nil), books("1", "2").toSet, 2)),
      on("no event counts a failure for it, and one that failed before keeps the failures it had"): factory =>
        Store[Task](ringing, factory, SettingAside.pausing()).use: store =>
          for
            desk <- staffed
            _ <- desk.answering(_ => ZIO.fail(Broken()))
            _ <- store.seed(automaton)(lend(alice, "failed"))
            _ <- store.settle((Bell = desk.ring))
            _ <- desk.refusing() *> advance(1.second)
            _ <- store.seed(automaton)(lend(alice, "new"))
            first <- store.settle((Bell = desk.ring))
            _ <- advance(1.minute)
            second <- store.settle((Bell = desk.ring))
            refused <- store.status.map(setAside)
            _ <- advance(2.minutes)
            _ <- desk.answering(_ => ZIO.fail(Broken()))
            failed <- store.settle((Bell = desk.ring))
          yield assertTrue(
            List(first, second).flatMap(_.failed).isEmpty,
            refused.map(_.failure.times) == List(1),
            failed.failed.map(_.failures) == List(2, 1)
          ),
      on("a pause takes nothing of the time for which an event is tried, whether it was refused or only waited"):
        factory =>
          Store[Task](GivingUp.patient, factory, SettingAside.pausing()).use: store =>
            // Whatever is lent later is rung for
            val failing = books("1", "2")
            val breaking = (book: BookId) => ZIO.fail(Broken()).when(failing.contains(book)).unit
            for
              desk <- staffed
              _ <- desk.answering(breaking)
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
              _ <- store.settle((Bell = desk.ring))
              _ <- advance(1.second) *> desk.refusing(Some(after(1.hour)))
              _ <- store.seed(automaton)(lend(alice, "3"))
              _ <- store.settle((Bell = desk.ring))
              _ <- desk.lately *> desk.answering(breaking) *> advance(1.hour - 1.second)
              tries <- List
                .range(0, 30)
                .traverse: second =>
                  store.settle((Bell = desk.ring)) *> desk.lately.map(_.map(_ -> second)) <* advance(1.second)
              open <- store.status.map(setAside)
            yield assertTrue(
              // One second was over as the pause began, so they fail as they would have without it until ten are
              failing.map(book => tries.flatten.collect { case (`book`, second) => second }) ==
                List.fill(2)(List(0, 2, 6, 9)),
              open.isEmpty
            )
      ,
      on("an event that fails while the runner pauses isn't given up for it, however long its call took since"):
        factory =>
          val settings = SettingAside.pausing(concurrency = 2)
          Store[Task](GivingUp.patient, factory, settings).use: store =>
            for
              desk <- staffed
              _ <- desk.answering(_ => ZIO.fail(Broken()))
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
              _ <- store.settle((Bell = desk.ring))
              _ <- advance(1.second)
              together <- gathering(2)
              until = after(1.hour)
              _ <- desk.answering:
                case BookId("1") => together *> ZIO.fail(Port.NotNow(Some(until)))
                case _           =>
                  together *> store.status.map(state).repeatUntil(_.contains(Status.State.Paused(until))) *> advance(
                    1.minute
                  ) *>
                    ZIO.fail(Broken())
              settled <- store.settle((Bell = desk.ring))
              open <- store.status.map(setAside)
            yield assertTrue(settled.failed.map(_.failures) == List(2), open.map(_.failure.times).toSet == Set(1, 2))
      ,
      on("a pause goes on after the store is reopened, by another version as well, and grows from there"): factory =>
        for
          desk <- staffed
          _ <- desk.refusing()
          before <- Store[Task](ringing, factory).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store.settle((Bell = desk.ring))
          _ <- advance(1.minute)
          // Refused once more by the next store, for two minutes now
          again <- Store[Task](ringing, factory).use(_.settle((Bell = desk.ring)))
          _ <- desk.lately *> advance(1.minute)
          (state, during) <- Store[Task](Ports.noticing, factory).use: store =>
            (store.status.map(state), store.settle((Bell = desk.ring))).tupled
          early <- desk.lately
          _ <- advance(1.minute)
          last <- Store[Task](Ports.noticing, factory).use(_.settle((Bell = desk.ring)))
        yield assertTrue(
          before == paused(after(1.minute)),
          again == paused(after(3.minutes)),
          state == Some(Status.State.Paused(after(3.minutes))),
          during == paused(after(3.minutes)),
          early.isEmpty,
          last == paused(after(7.minutes))
        ),
      on("every node's status shows until when an automation pauses, and that it runs once that is over"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory)).tupled.use: (store, other) =>
          for
            desk <- staffed
            _ <- desk.refusing()
            _ <- store.seed(automaton)(lend(alice, "1"))
            _ <- store.settle((Bell = desk.ring))
            during <- (store.status, other.status).tupled
            _ <- advance(1.minute)
            over <- (store.status, other.status).tupled
          yield assertTrue(
            state(during._1) == Some(Status.State.Paused(after(1.minute))),
            during._1 == during._2,
            state(over._1) == Some(Status.State.Running),
            over._1 == over._2
          ),
      on("signals report that a pause began, until when, each time it grows, and that the port answered again"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            _ <- Store[Task](ringing, factory, bell(concurrency = 2), record).use: store =>
              for
                desk <- staffed
                _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
                together <- gathering(2)
                _ <- desk.answering(_ => together *> ZIO.fail(Port.NotNow()))
                _ <- store.settle((Bell = desk.ring))
                _ <- desk.refusing(Some(after(1.hour))) *> advance(1.minute)
                _ <- store.settle((Bell = desk.ring))
                // Nothing tells of a settle that finds the pause
                _ <- store.settle((Bell = desk.ring))
                _ <- desk.open *> advance(1.hour)
                _ <- store.settle((Bell = desk.ring))
                _ <- store.seed(automaton)(lend(alice, "3"))
                _ <- store.settle((Bell = desk.ring))
              yield ()
            signals <- recorded.map(_.collect { case signal: (Signal.Runner | Signal.Automation) => signal })
          yield assertTrue(
            signals == List(
              Signal.Runner.Paused(runner, after(1.minute)),
              Signal.Runner.Paused(runner, after(1.hour)),
              Signal.Runner.Unpaused(runner)
            )
          )
      ,
      on("settling ends at a pause, even at one that is over by then, and the other automations go on"): factory =>
        val overtaken = (signal: Signal) =>
          signal match
            case _: Signal.Runner.Paused => advance(1.minute)
            case _                       => ZIO.unit
        Store[Task](Ports.noticing, factory, Store.Settings.default, overtaken).use: store =>
          for
            desk <- staffed
            _ <- desk.refusing()
            _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
            settled <- store.settle((Bell = desk.ring))
            rung <- desk.lately
            notices <- noticesIn(factory)
          yield assertTrue(settled == paused(after(1.minute)), rung == books("1"), notices == 2)
      ,
      on("a step does nothing while the automation pauses, and handles what was refused once that is over"): factory =>
        Store[Task](ringing, factory).use: store =>
          for
            desk <- staffed
            _ <- desk.refusing()
            _ <- store.seed(automaton)(lend(alice, "1"))
            refused <- store.step(ringLoans, (Bell = desk.ring))
            during <- store.step(ringLoans, (Bell = desk.ring))
            _ <- desk.open *> advance(1.minute)
            after <- store.step(ringLoans, (Bell = desk.ring))
          yield assertTrue(
            refused == Reaction.Unanswered(BookId("1"), Port.NotNow()),
            during == Reaction.Idle,
            after == Reaction.Called(BookId("1"))
          ),
      on("an automation that is switched off keeps its pause"): factory =>
        for
          desk <- staffed
          _ <- desk.refusing()
          _ <- Store[Task](ringing, factory).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store.settle((Bell = desk.ring))
          off <- Store[Task](ringing, factory, bell(enabled = false)).use(_.status.map(state))
          on <- Store[Task](ringing, factory).use(_.status.map(state))
        yield assertTrue(
          off == Some(Status.State.Disabled),
          on == Some(Status.State.Paused(after(1.minute)))
        )
    )

  /** What each of `count` calls waits for, so that they run at once: that all of them were made. */
  def gathering(count: Int): Task[Task[Unit]] =
    (Ref.make(0), Promise.make[Nothing, Unit]).mapN: (made, all) =>
      made.updateAndGet(_ + 1).flatMap(now => all.succeed(()).when(now >= count)) *> all.await
