package io.taig.grimm.scenario

import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Noticing.*
import io.taig.grimm.Port
import io.taig.grimm.Reaction
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.GivingUp.patient
import io.taig.grimm.scenario.GivingUp.tries
import io.taig.grimm.scenario.Handovers.eventually
import io.taig.grimm.scenario.Handovers.limit
import io.taig.grimm.scenario.Handovers.opened
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.scenario.Ports.*
import io.taig.grimm.scenario.SettingAside.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Crashed
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import io.taig.grimm.store.Tried
import zio.Promise
import zio.Ref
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
import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about an event whose process died while it was handled, which counts as a failure,
  * and one that was cut off in good order, which doesn't (ADR 0070). The node's clock is the test's, which stands still
  * unless a test moves it.
  */
object Crashes:
  /** What `body` finds while `settle`, given a bell that never answers for the cursed book, is stuck there. That is all
    * another node sees of a process that died: nothing it holds is given back.
    */
  def dying[A](settle: (BookId => Task[Unit]) => Task[Any])(body: Task[A]): Task[A] =
    for
      reached <- Promise.make[Nothing, Unit]
      handling <- settle(book => (reached.succeed(()) *> ZIO.never).when(book == cursed).unit).fork
      _ <- reached.await
      result <- body
      _ <- handling.interrupt
    yield result

  /** The next node on the database that `factory` opens finds no failure of the cursed book's loan, and rings for it.
    */
  def handledAtOnce(factory: Backend.Factory[Task]): Task[TestResult] =
    for
      (record, recorded) <- Conformance.recording
      bell <- ringer()
      (open, settled) <- Store[Task](ringing, factory, signals = record).use: store =>
        (store.status.map(setAside), store.settle((Bell = bell.ring))).tupled
      rung <- bell.lately
      signals <- recorded.map(automations)
    yield assertTrue(open.isEmpty, settled == Settled(Nil), rung == List(cursed), signals.isEmpty)

  /** What `signals` say of automations. */
  def automations(signals: List[Signal]): List[Signal] = signals.collect { case signal: Signal.Automation => signal }

  /** `factory`, and the id of the node that it opened last. */
  def identified(factory: Backend.Factory[Task]): Task[(Backend.Factory[Task], Task[UUID])] =
    Ref
      .make(UUID(0, 0))
      .map: last =>
        val noting = factory.map: backend =>
          new Forwarding(backend):
            override def node(id: UUID, version: Fingerprint) = backend.node(id, version).evalTap(_ => last.set(id))
        (noting, last.get)

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    val crashed = classOf[Crashed].getName

    suite("Crashes")(
      on("an event whose process died while it was handled failed once, and is tried again after its pause"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory, pausing())).tupled.use: (dead, store) =>
          for
            bell <- ringer()
            _ <- dead.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            (settled, first, failing, later) <- dying(ring => dead.settle((Bell = ring))):
              for
                settled <- store.settle((Bell = bell.ring))
                first <- bell.lately
                failing <- store.status.map(setAside(_).map(event => event.failure.times -> event.due))
                later <- tries(bell, 1 to 3)(store.settle((Bell = bell.ring)))
              yield (settled, first, failing, later)
            open <- store.status.map(setAside)
          yield assertTrue(
            settled.failed.map(_.failures) == List(1),
            first == books("2"),
            failing == List(1 -> Instant.EPOCH.plusSeconds(1)),
            later == List(1),
            open.isEmpty
          ),
      on("a signal reports the crash, and which node it was, before the one that says what comes of it"): factory =>
        for
          (record, recorded) <- Conformance.recording
          (noting, last) <- identified(factory)
          bell <- ringer()
          (node, settled) <- (Store[Task](ringing, noting), Store[Task](ringing, factory, pausing(), record)).tupled
            .use: (dead, store) =>
              for
                _ <- dead.seed(automaton)(lend(alice, "1"))
                node <- last
                settled <- dying(ring => dead.settle((Bell = ring)))(store.settle((Bell = bell.ring)))
                _ <- advance(1.second) *> store.settle((Bell = bell.ring))
              yield (node, settled)
          signals <- recorded.map(automations)
          loan <- loans(factory).map(_.head)
        yield assertTrue(
          settled == Settled(List(Settled.Failed(Tried.Event("RingLoans", loan), failures = 1)(Crashed(runner, node)))),
          settled.failed.map(_.cause) == List(Crashed(runner, node)),
          signals == List(
            Signal.Automation.Crashed("RingLoans", loan, node),
            Signal.Automation.SetAside("RingLoans", loan, failures = 1, crashed, retryIn = 1.second),
            Signal.Automation.Recovered("RingLoans", loan, failures = 1)
          )
        ),
      on("a step counts a crash and then handles what is next"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory)).tupled.use: (dead, store) =>
          for
            bell <- ringer()
            _ <- dead.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            reaction <- dying(ring => dead.step(ringLoans, (Bell = ring)))(store.step(ringLoans, (Bell = bell.ring)))
            failures <- store.status.map(setAside(_).map(_.failure.times))
          yield assertTrue(reaction == Reaction.Called(BookId("2")), failures == List(1)),
      on("an event that keeps crashing is given up once the time is over for which its automation tries it"): factory =>
        for
          (record, recorded) <- Conformance.recording
          bell <- ringer()
          (seconds, open) <- (Store[Task](patient, factory), Store[Task](patient, factory, pausing(), record)).tupled
            .use: (dead, store) =>
              for
                _ <- dead.seed(automaton)(lend(alice, "1"))
                // Every attempt ends in a crash, which the other node finds at once
                seconds <- List(0, 1, 2, 4, 3).traverse: pause =>
                  advance(pause.seconds) *>
                    dying(ring => dead.settle((Bell = ring)))(store.settle((Bell = bell.ring))).map(_.failed.size)
                _ <- advance(1.hour) *> store.settle((Bell = bell.ring))
                open <- store.status.map(setAside)
              yield (seconds, open)
          rung <- bell.lately
          signals <- recorded.map(automations)
          loan <- loans(factory).map(_.head)
        yield assertTrue(
          seconds == List(1, 1, 1, 1, 1),
          open.isEmpty,
          rung.isEmpty,
          signals.collect { case Signal.Automation.SetAside(_, `loan`, failures, `crashed`, pause) =>
            failures -> pause
          } ==
            List(1 -> 1.second, 2 -> 2.seconds, 3 -> 4.seconds, 4 -> 3.seconds),
          signals.lastOption == Some(Signal.Automation.GivenUp("RingLoans", loan, failures = 5, crashed))
        ),
      on("an event whose crash is found once its time is long over is tried at once, and given up if that fails"):
        factory =>
          (Store[Task](patient, factory), Store[Task](patient, factory, pausing())).tupled.use: (dead, store) =>
            for
              bell <- ringer(cursed)
              _ <- dead.seed(automaton)(lend(alice, "1"))
              (found, early, due) <- dying(ring => dead.settle((Bell = ring))):
                for
                  _ <- advance(365.days)
                  found <- store.settle((Bell = bell.ring))
                  early <- bell.lately
                  due <- store.status.map(setAside(_).map(_.due))
                yield (found, early, due)
              last <- store.settle((Bell = bell.ring))
              rung <- bell.lately
              open <- store.status.map(setAside)
            yield assertTrue(
              found.failed.map(_.failures) == List(1),
              early.isEmpty,
              due == List(Instant.EPOCH.plusSeconds(365.days.toSeconds)),
              last.failed.map(_.failures) == List(2),
              rung == List(cursed),
              open.isEmpty
            )
      ,
      on("an event that the node that runs the runners still handles is left to it, and others are handled"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory)).tupled.use: (running, store) =>
          for
            bell <- ringer()
            reached <- Promise.make[Nothing, Unit]
            _ <- running.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
            (settled, open) <- running
              .runners((Bell = (_: BookId) => reached.succeed(()) *> ZIO.never))
              .surround(reached.await *> (store.settle((Bell = bell.ring)), store.status.map(setAside)).tupled)
            rung <- bell.lately
          yield assertTrue(settled == Settled(Nil), open.isEmpty, rung == books("2")),
      on("an event that is refused as the runner pauses isn't tried anymore, so no crash after that counts for it"):
        factory =>
          (Store[Task](ringing, factory, bell(concurrency = 2)), Store[Task](ringing, factory)).tupled.use:
            (dead, store) =>
              for
                bell <- ringer()
                _ <- dead.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
                called <- Promise.make[Nothing, Unit]
                // The second one is refused once the first one is called, which it wouldn't be during a pause
                refusing = (ring: BookId => Task[Unit]) =>
                  (book: BookId) =>
                    if book == cursed then called.succeed(()) *> ring(book)
                    else called.await *> ZIO.fail(Port.NotNow())
                settled <- dying(ring => dead.settle((Bell = refusing(ring)))):
                  for
                    _ <- eventually(
                      store.status.map(state).map(_.contains(Status.State.Paused(Pauses.after(1.minute))))
                    )
                    _ <- eventually(tried(factory).map(_ == 1))
                    settled <- advance(1.minute) *> store.settle((Bell = bell.ring))
                  yield settled
                rung <- bell.lately
                loans <- loans(factory)
              yield assertTrue(settled.failed.map(_.tried.position) == loans.take(1), rung == books("2"))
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
              _ <- dying(ring => store.settle((Bell = ring)))(ZIO.unit)
              result <- handledAtOnce(factory)
            yield result,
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
      on("an event that failed before keeps the failures it had once another attempt is cut off, and is due at once"):
        factory =>
          for
            bell <- ringer(cursed)
            _ <- Store[Task](ringing, factory, pausing()).use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                _ <- store.settle((Bell = bell.ring))
                _ <- advance(1.second) *> dying(ring => store.settle((Bell = ring)))(ZIO.unit)
              yield ()
            _ <- bell.lately
            (open, rung, failures) <- Store[Task](ringing, factory, pausing()).use: store =>
              for
                open <- store.status.map(setAside(_).map(event => event.failure.times -> event.due))
                _ <- store.settle((Bell = bell.ring))
                rung <- bell.lately
                failures <- store.status.map(setAside(_).map(_.failure.times))
              yield (open, rung, failures)
          yield assertTrue(
            open == List(1 -> Instant.EPOCH.plusSeconds(1)),
            rung == List(cursed),
            failures == List(2)
          )
      ,
      on(
        "an event that is cut off as the store can't be written to counts a failure, as nothing tells it from a crash"
      ): factory =>
        for
          down <- Ref.make(false)
          bell <- ringer()
          _ <- Store[Task](ringing, Outages.lasting(factory, down.get)).use: store =>
            store.seed(automaton)(lend(alice, "1")) *>
              dying(ring => store.settle((Bell = ring)))(down.set(true))
          settled <- Store[Task](ringing, factory).use(_.settle((Bell = bell.ring)))
        yield assertTrue(settled.failed.map(_.failures) == List(1)),
      on(
        "a node that loses the runner lock and takes it again counts nothing that it cut off, even if it can't say so"
      ): factory =>
        for
          (record, recorded) <- Conformance.recording
          down <- Ref.make(false)
          asks <- Ref.make(0)
          reached <- Promise.make[Nothing, Unit]
          lost <- Promise.make[Nothing, Unit]
          free <- Promise.make[Nothing, Unit]
          rung <- Ref.make(0)
          losing = Deploys.withNodes(Outages.lasting(factory, down.get)): node =>
            new Forwarding.Node(node):
              // It loses the lock that it gets first, and gets the second one only once that is free
              override def runnerLock(tenure: TenureNumber) =
                Resource
                  .eval(asks.getAndUpdate(_ + 1).tap(ask => free.await.when(ask == 1)))
                  .flatMap: ask =>
                    node
                      .runnerLock(tenure)
                      .map(_.map(lock => if ask == 0 then Backend.RunnerLock(lost.await) else lock))
          // Only the first call is never answered
          ring = (_: BookId) => rung.update(_ + 1) *> reached.succeed(()).flatMap(ZIO.never.when(_)).unit
          (cut, after) <- Store[Task](ringing, losing, signals = record).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store
              .runners((Bell = ring))
              .surround:
                for
                  _ <- reached.await *> down.set(true) *> lost.succeed(())
                  _ <- eventually(recorded.map(_.exists { case Signal.Runner.LockLost(_) => true; case _ => false }))
                  cut <- tried(factory)
                  _ <- down.set(false) *> free.succeed(())
                  _ <- eventually(tried(factory).map(_ == 0))
                  after <- store.status.map(setAside)
                yield (cut, after)
          signals <- recorded.map(automations)
          rung <- rung.get
        yield assertTrue(cut == 1, after.isEmpty, rung == 2, signals.isEmpty),
      on("a takeover after a handover in good order costs no attempt, and failures and their pauses carry over"):
        factory =>
          for
            (record, recorded) <- Conformance.recording
            reached <- Promise.make[Nothing, Unit]
            bell <- ringer(cursed)
            // The first loan fails, and the second one is never answered
            ring = (book: BookId) => if book == cursed then bell.ring(book) else reached.succeed(()) *> ZIO.never
            running <- opened:
              Store[Task](ringing, factory, pausing())
                .evalTap(_.seed(automaton)(lend(alice, "1"), lend(alice, "2")))
                .flatTap(_.runners((Bell = ring)))
            _ <- reached.await *> bell.lately
            (open, settled, rung, later, failures) <- Store
              .prepare[Task](Ports.noticing, factory, pausing(), record)
              .use: prepared =>
                for
                  opening <- prepared.open.fork
                  _ <- eventually(recorded.map(_.exists { case Signal.Startup.Waiting(_, _) => true; case _ => false }))
                  _ <- running.close
                  next <- opening.join
                  open <- next.status.map(setAside(_).map(event => event.failure.times -> event.due))
                  settled <- next.settle((Bell = bell.ring))
                  rung <- bell.lately
                  later <- tries(bell, 1 to 2)(next.settle((Bell = bell.ring)))
                  failures <- next.status.map(setAside(_).map(_.failure.times))
                yield (open, settled, rung, later, failures)
            signals <- recorded
          yield assertTrue(
            signals.contains(Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true)),
            open == List(1 -> Instant.EPOCH.plusSeconds(1)),
            settled == Settled(Nil),
            rung == books("2"),
            later == List(1),
            failures == List(2),
            !signals.exists { case Signal.Automation.Crashed(_, _, _) => true; case _ => false }
          )
    ) @@ TestAspect.timeout(limit)

  /** How many events the database that `factory` opens says are being tried. */
  def tried(factory: Backend.Factory[Task]): Task[Int] =
    factory.backend.use(_.entries(runner, limit = None)).map(_.count(_.start.isDefined))
