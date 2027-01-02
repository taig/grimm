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
import io.taig.grimm.Reaction
import io.taig.grimm.scenario.Automations.noticesIn
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestClock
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

  val unnoticed = EventModel("Noticing")(events, EmptyTuple, Noticing.noticing, EmptyTuple, ringUnnoticed)

  val runner: RunnerId.Automation = RunnerId.Automation("RingLoans")

  /** What the bell's handler raises while it is broken. */
  final class Broken extends RuntimeException("The bell is broken")

  /** Settings that run the bell with a window of `concurrency` events, or switch it off. */
  def bell(concurrency: Int = 1, enabled: Boolean = true): Store.Settings =
    Store.Settings(automations = Map("RingLoans" -> Store.Settings.Automation(concurrency, enabled)))

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Ports")(
      on("a port whose handler raises has the event set aside, and is called for it again once its pause is over"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            for
              rung <- Ref.make(List.empty[BookId])
              broken <- Ref.make(true)
              ring = (book: BookId) => rung.update(_ :+ book) *> ZIO.whenZIO(broken.get)(ZIO.fail(Broken())).unit
              _ <- store.seed(automaton)(lend(alice, "1"))
              failed <- store.step(ringLoans, (Bell = ring))
              _ <- broken.set(false)
              paused <- store.step(ringLoans, (Bell = ring))
              _ <- TestClock.adjust(1.second)
              called <- store.step(ringLoans, (Bell = ring))
              done <- store.step(ringLoans, (Bell = ring))
              books <- rung.get
            yield assertTrue(
              failed match
                case Reaction.Unanswered(BookId("1"), _: Broken) => true
                case _                                           => false
              ,
              paused == Reaction.Idle,
              called == Reaction.Called(BookId("1")),
              done == Reaction.Idle,
              books == List(BookId("1"), BookId("1"))
            )
      ,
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
      on("a window of one handles the events in order, as long as none fails"): factory =>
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
            progress(status).values.forall(_ == Status.Progress(status.head, oldestPending = None)),
            notices == 2,
            books == List(BookId("1"), BookId("2"))
          ),
      on("a store refuses settings that give an automation a window of no event"): factory =>
        Store[Task](ringing, factory, bell(concurrency = 0)).use_.exit.map: exit =>
          assertTrue(exit match
            case Exit.Failure(cause) => cause.failureOption.contains(Defect.Windowless(runner, 0))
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
        val message = "The port (\"Bell\" : String) isn't bound"
        assertTrue(
          bound.isEmpty,
          unbound.exists(_.message.contains("which nothing binds")),
          misnamed.exists(_.message.contains(message)),
          mistyped.exists(_.message.contains(message)),
          unported.isEmpty
        )
      ,
      test("a hundred automations that call a port have it bound"):
        val bound = typeCheckErrors("""
          import io.taig.grimm.Hundred
          def run(store: io.taig.grimm.store.Store[zio.Task, Hundred.model.type], ring: Hundred.Bell.Handler[zio.Task]) =
            (store.runners((Bell = ring)), store.settle((Bell = ring)))
        """)
        assertTrue(bound.map(_.message) == Nil)
    )

  /** A handler of the bell that records the books it rings for in `rung`. */
  def recording(rung: Ref[List[BookId]]): BookId => Task[Unit] = book => rung.update(_ :+ book)

  /** The state of the bell's runner in `status`. */
  def state(status: Status): Option[Status.State] = status.runners.find(_.runner == runner).map(_.state)

  /** How far each runner of `status` came that goes through the events. */
  def progress(status: Status): Map[RunnerId, Status.Progress] = status.runners
    .collect:
      case Status.Runner.ReadModel(runner, progress, _)     => runner -> progress
      case Status.Runner.Automation(runner, progress, _, _) => runner -> progress
      case Status.Runner.Erasure(runner, progress, _)       => runner -> progress
    .toMap

  /** What `automation` began with and isn't done with, as `status` shows it. */
  def attempts(status: Status, automation: String): Status.Attempts[Position] = status.runners
    .collectFirst { case Status.Runner.Automation(RunnerId.Automation(`automation`), _, _, attempts) => attempts }
    .getOrElse(Status.Attempts.none)

  /** The checkpoint of the bell in the database `factory` opens, if it is registered. */
  def checkpoint(factory: Backend.Factory[Task]): Task[Option[Position]] =
    factory.backend.use(_.registry).map(_.get(RunnerId.Automation("RingLoans")).map(_.checkpoint))

  /** The positions of the loans in the database `factory` opens, in order. */
  def loans(factory: Backend.Factory[Task]): Task[List[Position]] =
    factory.backend.use: backend =>
      backend.head.flatMap(head =>
        backend.read(query(item("Borrowed")()), Position.start, head).map(_.position).compile.toList
      )
