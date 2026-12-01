package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Noticing
import io.taig.grimm.Noticing.*
import io.taig.grimm.Position
import io.taig.grimm.scenario.Automations.noticesIn
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Step
import io.taig.grimm.store.Store
import io.taig.grimm.store.Unanswered
import zio.Exit
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import scala.compiletime.testing.typeCheckErrors

/** The part of the conformance suite about the ports automations call, their concurrency window, switching them off and
  * on, and settling every runner: the fixture's bell, rung for every loan by an automation that calls it and nothing
  * else.
  */
object Ports:
  /** The bell, rung for every loan, alone. */
  val ringing = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringLoans)

  /** The bell beside an automation that issues a command, whose events a settle handles in turn. */
  val noticing = EventModel("Noticing")(events, EmptyTuple, Noticing.noticing, EmptyTuple, (ringLoans, noticeLoans))

  /** Rings the bell for a book lent to a member not noticed of it yet, then notices them of it. */
  val ringUnnoticed = io.taig.grimm
    .automation("RingUnnoticed")
    .triggeredBy(io.taig.grimm.Fixture.borrowed)
    .reads(e => (notices = Notices.of(e.member)))
    .calls(Bell)((event, state) => Option.unless(state.notices.contains(event.data.book))(event.data.book))
    .issues(Noticing.noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .drops(AlreadyNoticed, io.taig.grimm.Conflict)
    .metadata(_ => automaton)

  val unnoticed = EventModel("Noticing")(events, EmptyTuple, Noticing.noticing, EmptyTuple, ringUnnoticed)

  val runner: RunnerId = RunnerId.Automation("RingLoans")

  /** What the bell's handler raises while it is broken. */
  final class Broken extends RuntimeException("The bell is broken")

  /** Settings that run the bell with a window of `concurrency` events, or switch it off. */
  def bell(concurrency: Int = 1, enabled: Boolean = true): Store.Settings =
    quick.copy(automations = Map("RingLoans" -> Store.Settings.Automation(concurrency, enabled)))

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(f: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(f))

    suite("Ports")(
      on("a port whose handler raises stops its automation at the event, keeping its checkpoint, and is called again"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            for
              rung <- Ref.make(List.empty[BookId])
              broken <- Ref.make(true)
              ring = (book: BookId) => rung.update(_ :+ book) *> ZIO.whenZIO(broken.get)(ZIO.fail(Broken())).unit
              _ <- store.seed(automaton)(lend(alice, "1"))
              before <- checkpoint(factory)
              failed <- store.step(ringLoans, (Bell = ring)).exit
              kept <- checkpoint(factory)
              _ <- broken.set(false)
              called <- store.step(ringLoans, (Bell = ring))
              moved <- checkpoint(factory)
              books <- rung.get
            yield assertTrue(
              unanswered(failed) == Some("Bell"),
              kept == before,
              called == Step.Called,
              moved.exists(moved => before.exists(_ < moved)),
              books == List(BookId("1"), BookId("1"))
            )
      ,
      on(
        "a port whose handler raises makes its runner back off at the event, with the error's class, until it answers"
      ): factory =>
        for
          recorded <- Ref.make(List.empty[Signal])
          broken <- Ref.make(true)
          ring = (book: BookId) => ZIO.whenZIO(broken.get)(ZIO.fail(Broken())).unit
          (loan, stopped, resumed) <- Store[Task](ringing, factory, quick, signal => recorded.update(_ :+ signal))
            .use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                loan <- factory.backend.use(_.head)
                (stopped, resumed) <- store
                  .runners((Bell = ring))
                  .surround:
                    for
                      stopped <- store.status.repeatUntil(state(_).exists(_ != Status.State.Running))
                      _ <- broken.set(false)
                      resumed <- store.status.repeatUntil(status =>
                        status.runners.find(_.runner == runner).exists(_.checkpoint == status.head)
                      )
                    yield (stopped, resumed)
              yield (loan, stopped, resumed)
          signals <- recorded.get
        yield assertTrue(
          state(stopped) == Some(Status.State.BackingOff(loan, classOf[Broken].getName)),
          signals.exists:
            case Signal.Runner.BackingOff(`runner`, Some(at), exception, _) =>
              at == loan && exception == classOf[Broken].getName
            case _ => false
          ,
          signals.contains(Signal.Runner.Resumed(runner)),
          state(resumed) == Some(Status.State.Running)
        ),
      on(
        "a slow event holds the checkpoint while later ones in the window finish, so a crash redoes only those after it"
      ): factory =>
        for
          rung <- Ref.make(List.empty[BookId])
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
                    _ <- rung.get.repeatUntil(books => List("0", "2", "3").forall(book => books.contains(BookId(book))))
                    _ <- checkpoint(factory).repeatUntil(_ == Some(first))
                    // Long enough for the window to move past the slow event, if it did
                    _ <- ZIO.sleep(200.milliseconds)
                    held <- checkpoint(factory)
                  yield held
            yield (first, held)
          // The runners stopped while the slow event was still being handled, as a crash stops them
          _ <- rung.set(Nil)
          _ <- Store[Task](ringing, factory, bell(concurrency = 3)).use(_.settle((Bell = recording(rung))))
          again <- rung.get
        yield assertTrue(held == Some(first), again.sortBy(_.value) == List(BookId("1"), BookId("2"), BookId("3"))),
      on("each event reads the automation's model at the head when it is handled, after what earlier ones appended"):
        factory =>
          Store[Task](unnoticed, factory).use: store =>
            for
              rung <- Ref.make(List.empty[BookId])
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "1"))
              _ <- store.settle((Bell = recording(rung)))
              notices <- noticesIn(factory)
              books <- rung.get
            yield assertTrue(books == List(BookId("1")), notices == 1)
      ,
      on("a window of one handles the events strictly in order, as an outbox"): factory =>
        for
          rung <- Ref.make(List.empty[BookId])
          _ <- Store[Task](ringing, factory, bell(concurrency = 1)).use: store =>
            store.seed(automaton)(lend(alice, "3"), lend(alice, "1"), lend(alice, "2")) *>
              store.settle((Bell = recording(rung)))
          books <- rung.get
        yield assertTrue(books == List(BookId("3"), BookId("1"), BookId("2"))),
      on("an automation switched off keeps its checkpoint and shows so, and once on handles what came meanwhile"):
        factory =>
          for
            rung <- Ref.make(List.empty[BookId])
            (status, rungWhileOff) <- Store[Task](ringing, factory, bell(enabled = false)).use: store =>
              for
                _ <- store.seed(automaton)(lend(alice, "1"))
                _ <- store.settle((Bell = recording(rung)))
                _ <- store.runners((Bell = recording(rung))).surround(ZIO.sleep(200.milliseconds))
                status <- store.status
                books <- rung.get
              yield (status, books)
            kept <- checkpoint(factory)
            _ <- Store[Task](ringing, factory, bell()).use(_.settle((Bell = recording(rung))))
            books <- rung.get
          yield assertTrue(
            state(status) == Some(Status.State.Disabled),
            rungWhileOff.isEmpty,
            kept == Some(Position.start),
            books == List(BookId("1"))
          )
      ,
      on("settling runs every runner and automation until all are idle at the head"): factory =>
        Store[Task](noticing, factory).use: store =>
          for
            rung <- Ref.make(List.empty[BookId])
            _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
            _ <- store.settle((Bell = recording(rung)))
            status <- store.status
            notices <- noticesIn(factory)
            books <- rung.get
          yield assertTrue(
            status.runners.forall(runner => runner.checkpoint == status.head && runner.oldestPending.isEmpty),
            notices == 2,
            books == List(BookId("1"), BookId("2"))
          ),
      on("settling raises what would stop a runner"): factory =>
        Store[Task](ringing, factory).use: store =>
          for
            _ <- store.seed(automaton)(lend(alice, "1"))
            exit <- store.settle((Bell = (_: BookId) => ZIO.fail(Broken()))).exit
          yield assertTrue(unanswered(exit) == Some("Bell")),
      on("a store refuses settings that give an automation a window of no event"): factory =>
        Store[Task](ringing, factory, bell(concurrency = 0)).use_.exit.map: exit =>
          assertTrue(exit match
            case Exit.Failure(cause) => cause.failureOption.contains(Defect.Windowless("RingLoans", 0))
            case Exit.Success(_)     => false),
      test("the runners and settling compile only once every port the automations call is bound to a handler"):
        val bound = typeCheckErrors("""
          import io.taig.grimm.Noticing.*
          import io.taig.grimm.scenario.Ports.*
          def run(store: io.taig.grimm.store.Store[zio.Task, ringing.type], ring: Bell.Handler[zio.Task]) =
            (store.runners((Bell = ring)), store.settle((Bell = ring)), store.step(ringLoans, (Bell = ring)))
        """)
        val unbound = typeCheckErrors("""
          import io.taig.grimm.scenario.Ports.*
          def run(store: io.taig.grimm.store.Store[zio.Task, ringing.type]) = store.runners
        """)
        val misnamed = typeCheckErrors("""
          import io.taig.grimm.Noticing.*
          import io.taig.grimm.scenario.Ports.*
          def run(store: io.taig.grimm.store.Store[zio.Task, ringing.type], ring: Bell.Handler[zio.Task]) =
            store.settle((Chime = ring))
        """)
        val mistyped = typeCheckErrors("""
          import io.taig.grimm.scenario.Ports.*
          def run(store: io.taig.grimm.store.Store[zio.Task, ringing.type]) =
            store.runners((Bell = (_: String) => zio.ZIO.unit))
        """)
        val unported = typeCheckErrors("""
          import io.taig.grimm.Noticing.*
          def run(store: io.taig.grimm.store.Store[zio.Task, model.type]) = (store.runners, store.step(noticeLoans))
        """)
        val message = "The port Bell isn't bound"
        assertTrue(
          bound.isEmpty,
          unbound.exists(_.message.contains("which nothing binds")),
          misnamed.exists(_.message.contains(message)),
          mistyped.exists(_.message.contains(message)),
          unported.isEmpty
        )
    ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(3.minutes)

  /** A handler of the bell that records the books it rings for in `rung`. */
  def recording(rung: Ref[List[BookId]]): BookId => Task[Unit] = book => rung.update(_ :+ book)

  /** The state of the bell's runner in `status`. */
  def state(status: Status): Option[Status.State] = status.runners.find(_.runner == runner).map(_.state)

  /** The checkpoint of the bell in the database `factory` opens, if it is registered. */
  def checkpoint(factory: Backend.Factory[Task]): Task[Option[Position]] =
    factory.backend.use(_.automations).map(_.find(_.name == "RingLoans").map(_.checkpoint))

  /** The positions of the loans in the database `factory` opens, in order. */
  def loans(factory: Backend.Factory[Task]): Task[List[Position]] =
    factory.backend.use: backend =>
      backend.head.flatMap(head =>
        backend.read(query(item("Borrowed")()), Position.start, head).map(_.position).compile.toList
      )

  /** The name of the port that `exit` failed to get an answer from, if it did. */
  def unanswered(exit: Exit[Throwable, ?]): Option[String] = exit match
    case Exit.Failure(cause) => cause.failureOption.collect { case Unanswered("RingLoans", port, _) => port }
    case Exit.Success(_)     => None
