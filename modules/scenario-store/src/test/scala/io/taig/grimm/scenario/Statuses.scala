package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Port
import io.taig.grimm.Wishing.*
import io.taig.grimm.command
import io.taig.grimm.job
import io.taig.grimm.port
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Dues.given
import io.taig.grimm.scenario.Handovers.limit
import io.taig.grimm.scenario.NoticingScenarios.lend
import io.taig.grimm.scenario.Ports.Broken
import io.taig.grimm.scenario.Ports.loans
import io.taig.grimm.scenario.Ports.progress
import io.taig.grimm.scenario.Ports.ringing
import io.taig.grimm.scenario.SettingAside.advance
import io.taig.grimm.scenario.SettingAside.books
import io.taig.grimm.scenario.WishingScenarios.alice
import io.taig.grimm.scenario.WorkingOff.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Backlog
import io.taig.grimm.store.Crashed
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.otter.component.JsonComponent.int
import io.taig.otter.component.JsonComponent.string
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

/** The part of the conformance suite about what the status shows of a job, and of what an automation attempts (ADR
  * 0074). The node's clock is the test's, which stands still unless a test moves it.
  */
object Statuses:
  private val unanswered = classOf[Closed].getName

  private val broken = classOf[Broken].getName

  val Courier = port("Courier", request = string, response = int)

  val noting =
    command[Dues.Errand]("Note")
      .emits(Dues.noted)
      .decide((input, _, _, _) => Right(Accept(List(Dues.noted(input)), ())))

  /** Has the errand run that was noted last, the one row of a read model without keys. */
  val runLatest = job("RunLatest")
    .takes(Dues.Last.open)
    .calls(Courier)((row, _) => Some(row.state.id))
    .issues(noting)((row, _, minutes) => Some(row.state.copy(due = row.state.due.plusSeconds(minutes * 60L))))
    .givesUp(attempts = 3)(noting)((row, _) => row.state.copy(due = Dues.noon))
    .metadata(_ => ())

  val errands =
    EventModel("Errands")(
      Events(Dues.noted),
      EmptyTuple,
      commands = noting,
      readModels = Dues.Last,
      EmptyTuple,
      runLatest
    )

  /** What `status` shows of its one job. The models of this suite have one of it at most. */
  def jobOf(status: Status): Option[Status.Runner.Job] =
    status.runners.collectFirst { case job: Status.Runner.Job => job }

  /** What `status` shows of the bell's automation. */
  def bellOf(status: Status): Option[Status.Runner.Automation] =
    status.runners.collectFirst { case automation: Status.Runner.Automation => automation }

  /** What was begun with if all of it was set aside, which is `failed`. */
  def aside[A](failed: Status.Failed[A]*): Status.Attempts[A] =
    Status.Attempts.none.copy(setAside = Status.SetAside(failed.toList, others = 0))

  /** `count` rows, the `first` of which is due first. */
  def rows(count: Long, first: Instant): Option[Backlog.Rows] = Some(Backlog.Rows(count, first))

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Statuses")(
      on("a job shows how many rows are due and since when, and how many are due later and when the next one is"):
        factory =>
          Store[Task](placings, factory).use: store =>
            for
              empty <- store.status.map(jobOf)
              _ <- store.seed(automaton)(
                wishes("1", due = after(1.hour)),
                wishes("2", due = after(2.hours)),
                wishes("3", due = after(3.hours)),
                wishes("4", due = after(4.hours), priority = 9)
              )
              _ <- advance(2.hours)
              shown <- store.status.map(jobOf)
            yield assertTrue(
              empty.map(_.backlog) == Some(Backlog(due = None, later = None)),
              shown.map(_.backlog) ==
                Some(Backlog(due = rows(2, first = after(1.hour)), later = rows(2, first = after(3.hours))))
            )
      ,
      on("a job lists the rows that failed by their keys alone, and counts them as due again once their pause is over"):
        factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              dealer <- dealer(BookId("Persuasion"))
              _ <- store.seed(automaton)(wishes("1", book = Some("Persuasion")))
              position <- head(factory)
              _ <- store.seed(automaton)(wishes("2", due = after(1.hour)))
              _ <- store.settle((Supplier = dealer.answer))
              once <- store.status
              _ <- advance(1.second)
              over <- store.status.map(jobOf)
              _ <- store.settle((Supplier = dealer.answer))
              twice <- store.status.map(jobOf)
              row = Status.Row(List("1"), position)
              later = rows(1, first = after(1.hour))
            yield assertTrue(
              jobOf(once).map(_.attempts) ==
                Some(
                  aside(
                    Status
                      .Failed(row, Status.Failure(since = Instant.EPOCH, times = 1, unanswered), due = after(1.second))
                  )
                ),
              jobOf(once).map(_.backlog) == Some(Backlog(due = None, later)),
              List("Persuasion", alice.value).forall(!once.toString.contains(_)),
              over.map(_.attempts) == jobOf(once).map(_.attempts),
              over.map(_.backlog) == Some(Backlog(due = rows(1, first = after(0.seconds)), later)),
              twice.map(_.attempts) ==
                Some(
                  aside(
                    Status
                      .Failed(row, Status.Failure(since = Instant.EPOCH, times = 2, unanswered), due = after(3.seconds))
                  )
                ),
              twice.map(_.backlog) == Some(Backlog(due = None, later))
            )
      ,
      on("a job's rows that are due are those it takes by then, whatever became of those it tried before"): factory =>
        Store[Task](placings, factory, pausing()).use: store =>
          for
            dealer <- dealer()
            _ <- dealer.answering(_ => ZIO.fail(Closed()))
            _ <- store.seed(automaton)(wishes("again"))
            _ <- store.settle((Supplier = dealer.answer)) *> advance(500.millis)
            _ <- store.seed(automaton)(List("changed", "denied", "waiting").map(wishes(_))*)
            _ <- store.settle((Supplier = dealer.answer)) *> advance(500.millis) *> dealer.lately
            _ <- store.seed(automaton)(
              wishes("changed", book = Some("better")),
              wishes("new", due = after(1.second)),
              wishes("later", due = after(1.hour))
            )
            _ <- store.execute(refusing)(Denial(WishId("denied"), alice, BookId("denied")), automaton)
            shown <- store.status.map(jobOf)
            _ <- store.settle((Supplier = dealer.answer))
            asked <- dealer.lately
          yield assertTrue(
            asked.toSet == books("again", "better", "new").toSet,
            shown.map(_.backlog) ==
              Some(Backlog(due = rows(asked.size, first = Instant.EPOCH), later = rows(1, first = after(1.hour)))),
            // Nothing is said of the rows that changed, or that aren't on the list anymore
            shown.map(_.attempts.setAside.most.map(_.attempted.key)) == Some(List(List("again"), List("waiting")))
          ),
      on("a job lists no row that failed but that its lookup doesn't find anymore, though nothing changed it"):
        factory =>
          for
            failed <- Store[Task](placings, factory).use: store =>
              store.seed(automaton)(wishes("1")) *>
                store.settle((Supplier = (_: BookId) => ZIO.fail(Closed()))) *> store.status.map(jobOf)
            shown <- Store[Task](reopening, factory).use(_.status.map(jobOf))
          yield assertTrue(
            failed.map(_.attempts.setAside.count) == Some(1),
            shown.map(_.attempts) == Some(Status.Attempts.none),
            shown.map(_.backlog) == Some(Backlog(due = None, later = None))
          )
      ,
      on("every node shows which row a job works on, and how that failed before, and doesn't count it as due"):
        factory =>
          (Store[Task](placings, factory, pausing()), Store[Task](placings, factory)).tupled.use: (running, other) =>
            for
              reached <- Promise.make[Nothing, Unit]
              _ <- running.seed(automaton)(wishes("1", priority = 2))
              position <- head(factory)
              _ <- running.seed(automaton)(wishes("2"))
              _ <- running.settle((Supplier = (_: BookId) => ZIO.fail(Closed())))
              _ <- running.seed(automaton)(wishes("2", book = Some("better"))) *> advance(1.second)
              (shown, elsewhere, changed) <- running
                .runners((Supplier = (_: BookId) => reached.succeed(()) *> ZIO.never))
                .surround:
                  for
                    _ <- reached.await
                    shown <- running.status
                    elsewhere <- other.status
                    _ <- other.seed(automaton)(wishes("1", book = Some("better")))
                    changed <- other.status.map(jobOf)
                  yield (shown, elsewhere, changed)
              failure = Status.Failure(since = Instant.EPOCH, times = 1, unanswered)
            yield assertTrue(
              jobOf(shown).map(_.attempts) == Some(
                Status.Attempts.none
                  .copy(running = List(Status.Running(Status.Row(List("1"), position), Some(failure))))
              ),
              jobOf(shown).map(_.backlog) == Some(Backlog(due = rows(1, first = Instant.EPOCH), later = None)),
              shown.runnerLock.isDefined,
              // Not all of it, as the erasure runner goes on meanwhile
              (jobOf(elsewhere), elsewhere.runnerLock) == (jobOf(shown), shown.runnerLock),
              // It works on a row that isn't there anymore, and will take the one that is
              changed.map(_.attempts) == Some(Status.Attempts.none),
              changed.map(_.backlog) == Some(Backlog(due = rows(2, first = Instant.EPOCH), later = None))
            )
      ,
      on("a job shows a row apart whose node is gone, until the crash is counted as a failure"): factory =>
        for
          (identified, node) <- Crashes.identified(factory)
          outcome <- (Store[Task](placings, identified), Store[Task](placings, factory, pausing())).tupled.use:
            (dead, store) =>
              for
                dealer <- dealer()
                _ <- dead.seed(automaton)(wishes("1"))
                position <- head(factory)
                node <- node
                (crashed, counted) <- dying(supply => dead.settle((Supplier = supply))):
                  (store.status.map(jobOf) <* store.settle((Supplier = dealer.answer)), store.status.map(jobOf)).tupled
              yield (Status.Row(List("1"), position), node, crashed, counted)
          (row, node, crashed, counted) = outcome
          failure = Status.Failure(since = Instant.EPOCH, times = 1, classOf[Crashed].getName)
        yield assertTrue(
          crashed.map(_.attempts) ==
            Some(Status.Attempts.none.copy(crashed = List(Status.Crashed(row, failure = None, node)))),
          crashed.map(_.backlog) == Some(Backlog(due = None, later = None)),
          counted.map(_.attempts) == Some(aside(Status.Failed(row, failure, due = after(1.second))))
        ),
      on("every node shows until when a job pauses, what is due meanwhile, and that it runs once that is over"):
        factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory)).tupled.use: (store, other) =>
            for
              _ <- store.seed(automaton)(wishes("1"), wishes("2"))
              _ <- store.settle((Supplier = (_: BookId) => ZIO.fail(Port.NotNow(Some(after(1.minute))))))
              during <- (store.status, other.status).tupled
              _ <- advance(1.minute)
              over <- (store.status, other.status).tupled
              backlog = Backlog(due = rows(2, first = Instant.EPOCH), later = None)
              none = Status.Attempts.none
            yield assertTrue(
              jobOf(during._1) ==
                Some(
                  Status.Runner.Job(
                    runner,
                    backlog,
                    Status.State.Paused(since = Instant.EPOCH, until = after(1.minute)),
                    none,
                    none
                  )
                ),
              during._1 == during._2,
              jobOf(over._1) == Some(Status.Runner.Job(runner, backlog, Status.State.Running, none, none)),
              over._1 == over._2
            )
      ,
      on("a job that is switched off shows so, and what it would have to do"): factory =>
        (Store[Task](placings, factory, pausing()), Store[Task](placings, factory, pausing(enabled = false))).tupled
          .use: (store, off) =>
            for
              _ <- store.seed(automaton)(wishes("1"))
              _ <- store.settle((Supplier = (_: BookId) => ZIO.fail(Closed())))
              _ <- store.seed(automaton)(wishes("2"))
              on <- store.status.map(jobOf)
              off <- off.status.map(jobOf)
            yield assertTrue(
              on.map(_.state) == Some(Status.State.Running),
              on.map(_.attempts.setAside.count) == Some(1),
              off == on.map(_.copy(state = Status.State.Disabled))
            ),
      on("a job with many rows that failed says how many they are, and lists those that failed most, due first"):
        factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            val names = List.range(10, 40).map(_.toString)
            val supply = (_: BookId) => ZIO.fail(Closed())
            for
              _ <- store.seed(automaton)(wishes("twice"))
              _ <- store.settle((Supplier = supply)) *> advance(1.second)
              _ <- store.seed(automaton)(names.take(18).map(wishes(_))*)
              _ <- store.settle((Supplier = supply)) *> advance(500.millis)
              _ <- store.seed(automaton)(names.drop(18).map(wishes(_))*)
              _ <- store.settle((Supplier = supply))
              shown <- store.status.map(jobOf)
              setAside = shown.fold(Status.SetAside.nothing)(_.attempts.setAside)
              keys = setAside.most.map(_.attempted.key.mkString)
            yield assertTrue(
              setAside.count == 31,
              setAside.others == 11,
              keys.size == Status.SetAside.listed,
              keys.head == "twice",
              keys.slice(1, 19).toSet == names.take(18).toSet,
              names.drop(18).contains(keys.last)
            )
      ,
      on("a job lists the rows that it gives up apart from those that it tries again, and as many of them"): factory =>
        // Alice never joined, so the last command is refused
        Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
          val supply = (_: BookId) => ZIO.fail(Closed())
          for
            _ <- store.seed(automaton)(List.range(0, 25).map(wish => wishes(wish.toString))*)
            _ <- List(1.second, 2.seconds).traverse(store.settle((Supplier = supply)) *> advance(_))
            _ <- store.settle((Supplier = supply))
            _ <- store.seed(automaton)(wishes("new"))
            position <- head(factory)
            _ <- store.settle((Supplier = supply))
            shown <- store.status.map(jobOf)
            _ <- advance(4.seconds)
            over <- store.status.map(jobOf)
            givingUp = shown.fold(Status.SetAside.nothing)(_.givingUp.setAside)
          yield assertTrue(
            shown.map(_.attempts) == Some(
              aside(
                Status.Failed(
                  Status.Row(List("new"), position),
                  Status.Failure(since = after(3.seconds), times = 1, unanswered),
                  due = after(4.seconds)
                )
              )
            ),
            givingUp.most.size == Status.SetAside.listed,
            givingUp.others == 5,
            givingUp.most.map(failed => failed.failure -> failed.due).distinct ==
              List(
                Status.Failure(since = Instant.EPOCH, times = 4, classOf[Defect.Undropped].getName) -> after(7.seconds)
              ),
            shown.map(_.backlog) == Some(Backlog(due = None, later = None)),
            over.map(_.backlog) == Some(Backlog(due = rows(26, first = Instant.EPOCH), later = None))
          )
      ,
      on("a row that used up its attempts is due, and given up, before its last command was ever issued"): factory =>
        for
          exhausted <- Attempts.exhausting(factory)
          shown <- Store[Task](placings, factory).use(_.status.map(jobOf))
        yield exhausted && assertTrue(
          shown.map(_.backlog) == Some(Backlog(due = rows(1, first = Instant.EPOCH), later = None)),
          shown.map(_.attempts) == Some(Status.Attempts.none),
          shown.map(_.givingUp.setAside.most.map(_.failure)) ==
            Some(List(Status.Failure(since = after(1.second), times = 3, unanswered))),
          shown.map(_.givingUp.setAside.others) == Some(0)
        ),
      on("every node shows for which row a job issues its last command, and apart if its node is gone"): factory =>
        for
          _ <- Attempts.exhausting(factory)
          reached <- Promise.make[Nothing, Unit]
          dealer <- dealer()
          stuck = Store[Task](placings, Attempts.appending(factory, reached))
          outcome <- (stuck, Store[Task](placings, factory)).tupled.use: (stuck, other) =>
            for
              running <- stuck
                .runners((Supplier = dealer.answer))
                .surround(reached.await *> other.status.map(jobOf))
              again <- Promise.make[Nothing, Unit]
              crashed <- Store[Task](placings, Attempts.appending(factory, again)).use: dead =>
                dead
                  .settle((Supplier = dealer.answer))
                  .fork
                  .flatMap: settling =>
                    again.await *> other.status.map(jobOf) <* settling.interrupt
            yield (running, crashed)
          (running, crashed) = outcome
          failure = Some(Status.Failure(since = after(1.second), times = 3, unanswered))
        yield assertTrue(
          running.map(_.givingUp.running.map(_.failure)) == Some(List(failure)),
          running.map(job => (job.givingUp.crashed, job.givingUp.setAside)) == Some((Nil, Status.SetAside.nothing)),
          crashed.map(_.givingUp.crashed.map(_.failure)) == Some(List(failure)),
          List(running, crashed).flatten.map(_.attempts) == List.fill(2)(Status.Attempts.none),
          List(running, crashed).flatten.map(_.backlog) == List.fill(2)(Backlog(due = None, later = None))
        ),
      on("a job shows the one row of a read model without keys by a key that holds nothing"): factory =>
        Store[Task](errands, factory).use: store =>
          for
            _ <- store.seed(())(Dues.noted(Dues.Errand("1", Instant.EPOCH)))
            due <- store.status.map(jobOf)
            _ <- store.settle((Courier = (_: String) => ZIO.fail(Closed())))
            failed <- store.status.map(jobOf)
            position <- head(factory)
          yield assertTrue(
            due.map(_.backlog) == Some(Backlog(due = rows(1, first = Instant.EPOCH), later = None)),
            failed.map(_.backlog) == Some(Backlog(due = None, later = None)),
            failed.map(_.attempts.setAside.most.map(_.attempted)) == Some(List(Status.Row(key = Nil, position)))
          ),
      on("an automation that set many events aside says how many, and lists those that failed most, due first"):
        factory =>
          Store[Task](ringing, factory, SettingAside.pausing()).use: store =>
            val names = List.range(0, 30).map(_.toString)
            val ring = (_: BookId) => ZIO.fail(Broken())
            for
              _ <- store.seed(automaton)(names.take(2).map(lend(alice, _))*)
              _ <- store.settle((Bell = ring)) *> advance(1.second)
              _ <- store.seed(automaton)(names.drop(2).map(lend(alice, _))*)
              _ <- store.settle((Bell = ring))
              loans <- loans(factory)
              shown <- store.status.map(bellOf)
              setAside = shown.fold(Status.SetAside.nothing)(_.attempts.setAside)
            yield assertTrue(
              setAside.others == 10,
              setAside.most.take(2) == loans
                .take(2)
                .map(
                  Status.Failed(
                    _,
                    Status.Failure(since = Instant.EPOCH, times = 2, broken),
                    due = Instant.EPOCH.plusSeconds(3)
                  )
                ),
              setAside.most.map(_.failure.times) == List(2, 2) ++ List.fill(18)(1)
            )
      ,
      on("every node shows which event an automation works on, and one apart whose node is gone"): factory =>
        (Store[Task](ringing, factory), Store[Task](ringing, factory)).tupled.use: (running, other) =>
          for
            reached <- Promise.make[Nothing, Unit]
            _ <- running.seed(automaton)(lend(alice, "1"))
            (shown, elsewhere) <- running
              .runners((Bell = (_: BookId) => reached.succeed(()) *> ZIO.never))
              .surround(reached.await *> (running.status, other.status).tupled)
            crashed <- Crashes.dying(ring => running.settle((Bell = ring)))(other.status)
            loans <- loans(factory)
          yield assertTrue(
            bellOf(shown).map(_.attempts) ==
              Some(Status.Attempts.none.copy(running = loans.map(Status.Running(_, failure = None)))),
            (bellOf(elsewhere), elsewhere.runnerLock) == (bellOf(shown), shown.runnerLock),
            bellOf(crashed).map(_.attempts.running) == Some(Nil),
            bellOf(crashed).map(_.attempts.crashed.map(_.attempted)) == Some(loans)
          ),
      on("an event that an automation took but that its port refused is still pending, since it was recorded"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              settled <- store.settle((Bell = (_: BookId) => ZIO.fail(Port.NotNow(Some(after(1.minute))))))
              _ <- advance(10.seconds)
              status <- store.status
            yield assertTrue(
              settled == Settled(failed = Nil, paused = List(Settled.Paused(Ports.runner, after(1.minute)))),
              bellOf(status).map(_.attempts) == Some(Status.Attempts.none),
              progress(status).get(Ports.runner) == Some(Status.Progress(status.head, oldestPending = Some(10.seconds)))
            )
    ) @@ TestAspect.timeout(limit)
