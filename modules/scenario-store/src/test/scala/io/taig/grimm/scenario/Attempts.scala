package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Port
import io.taig.grimm.Reaction
import io.taig.grimm.ReadModel
import io.taig.grimm.Wishing.*
import io.taig.grimm.command
import io.taig.grimm.job
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Handovers.eventually
import io.taig.grimm.scenario.Handovers.limit
import io.taig.grimm.scenario.Handovers.opened
import io.taig.grimm.scenario.SettingAside.advance
import io.taig.grimm.scenario.SettingAside.books
import io.taig.grimm.scenario.SettingAside.classes
import io.taig.grimm.scenario.WishingScenarios.alice
import io.taig.grimm.scenario.WishingScenarios.arrival
import io.taig.grimm.scenario.WishingScenarios.bob
import io.taig.grimm.scenario.WorkingOff.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Crashed
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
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
import zio.test.live
import zio.test.suite
import zio.test.test

import java.time.Instant
import scala.concurrent.duration.*

/** The part of the conformance suite about how often a job tries a row that fails, and what it does once it gives the
  * row up (ADR 0072). The node's clock is the test's, which stands still unless a test moves it.
  */
object Attempts:
  /** Notes a wish by reminding the member as often as the supplier says, which the row of the wish doesn't show. */
  val noting = command[Order]("Note")
    .emits(reminded)
    .decide: (input, _, _, _) =>
      Right(Accept(List.fill(input.number)(reminded(Reminded(input.member, Instant.EPOCH))), ()))

  /** Has every wish noted, which stays open. */
  val noteWishes = job("NoteWishes")
    .takes(OpenWishes.byUrgency)(true)
    .calls(Supplier)((row, _) => Some(row.state.book))
    .issues(noting)((row, _, number) => Some(Order(row.key, row.state.member, row.state.book, number)))
    .givesUp(attempts = 2)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  val notes =
    EventModel("Wishing")(
      events,
      EmptyTuple,
      commands = (noting, refusing),
      readModels = OpenWishes,
      EmptyTuple,
      noteWishes
    )

  /** Has the member wish for a better book instead. */
  val renewing = command[Order]("Renew")
    .emits(wished)
    .decide: (input, _, _, _) =>
      Right(Accept(List(wished(Wished(input.wish, input.member, BookId("better"), priority = 1, Instant.EPOCH))), ()))

  /** Has every wish renewed, which changes it, but leaves it open. */
  val renewWishes = job("RenewWishes")
    .takes(OpenWishes.byUrgency)(true)
    .calls(Supplier)((row, _) => Some(row.state.book))
    .issues(renewing)((row, _, number) => Some(Order(row.key, row.state.member, row.state.book, number)))
    .givesUp(attempts = 2)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  val renewals =
    EventModel("Wishing")(events, EmptyTuple, (renewing, refusing), OpenWishes, EmptyTuple, renewWishes)

  /** The next application version, which also keeps when each member is reminded. */
  val next = EventModel("Wishing")(
    events,
    EmptyTuple,
    (placing, refusing),
    (OpenWishes, Reminders),
    EmptyTuple,
    placeOrders
  )

  /** `factory`, whose stores get stuck for good as they look for what to do next, once `stuck` is set. */
  def resting(factory: Backend.Factory[Task], stuck: Promise[Nothing, Unit]): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def startable(
            id: ReadModel.Id,
            lookup: String,
            arguments: List[Option[io.circe.Json]],
            runner: RunnerId,
            at: Instant,
            limit: Int
        ) = ZIO.never.whenZIO(stuck.isDone) *> backend.startable(id, lookup, arguments, runner, at, limit)

  /** `factory`, whose stores get stuck for good as they append anything, which they say by then. */
  def appending(factory: Backend.Factory[Task], reached: Promise[Nothing, Unit]): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def appending[A](body: Backend.Appending[Task] => Task[A]) = reached.succeed(()) *> ZIO.never

  /** Has the first wish fail three times, as often as the job tries it, in the database that `factory` opens, and ends
    * before the job gives it up.
    */
  def exhausting(factory: Backend.Factory[Task]): Task[TestResult] =
    for
      stuck <- Promise.make[Nothing, Unit]
      dealer <- dealer(books("1")*)
      (asked, left) <- Store[Task](placings, resting(factory, stuck), pausing()).use: store =>
        for
          _ <- store.seed(automaton)(wishes("1"))
          _ <- tries(dealer, 1 to 2)(store.settle((Supplier = dealer.supply)))
          _ <- store.settle((Supplier = dealer.supply))
          asked <- dealer.lately
          _ <- dealer.answering(_ => stuck.succeed(()) *> ZIO.fail(Closed()))
          last <- advance(2.seconds) *> store.settle((Supplier = dealer.supply)).fork
          _ <- eventually(failures(factory).map(_ == List(3)))
          _ <- last.interrupt
          left <- failures(factory)
        yield (asked, left)
    yield assertTrue(asked.isEmpty, left == List(3))

  /** `factory`, except that `happening` happens as soon as a store began to give up a row that failed three times. */
  def givingUp(factory: Backend.Factory[Task])(happening: Task[Unit]): Backend.Factory[Task] =
    factory.map: backend =>
      new Forwarding(backend):
        override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
          Ref
            .make(false)
            .flatMap: begun =>
              backend.transaction: transaction =>
                body:
                  new Forwarding.Transaction(transaction):
                    override def swapEntry(runner: RunnerId, from: Backend.Entry, next: Option[Backend.Entry]) =
                      transaction.swapEntry(runner, from, next) <*
                        begun.set(from.failure.exists(_.times == 3) && next.exists(_.start.isDefined))
              <* happening.whenZIO(begun.get)

  /** How often each row failed that the job placed no order for yet, in the database that `factory` opens. */
  def failures(factory: Backend.Factory[Task]): Task[List[Int]] =
    factory.backend.use(_.entries(runner, limit = None)).map(_.flatMap(_.failure).map(_.times))

  /** At which of the `seconds`, each a second after the one before, `dealer` was asked for a book, as `settle` ran at
    * it.
    */
  def tries(dealer: Dealer, seconds: Range)(settle: Task[Any]): Task[List[Int]] =
    dealer.lately *> seconds.toList
      .traverse(second => advance(1.second) *> settle *> dealer.lately.map(_.as(second)))
      .map(_.flatten)

  /** What `job` tries of the first wish, whose row the last event in the database that `factory` opens is in. */
  def tried(job: String, factory: Backend.Factory[Task]): Task[Tried.Row] =
    head(factory).map(Tried.Row(job, List("1"), _))

  /** What `settled` says failed as it left its row as it was, and how often. */
  def unmoved(settled: Settled): List[(Throwable, Int)] =
    settled.failed
      .map(failed => failed.cause -> failed.failures)
      .collect { case (unmoved: Defect.Unmoved, failures) => unmoved -> failures }

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Attempts")(
      on("a row that keeps failing is tried as often as its job declares, and then the last command takes it off"):
        factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              dealer <- dealer(books("1")*)
              _ <- store.seed(automaton)(wishes("1", priority = 2), wishes("2"))
              _ <- store.settle((Supplier = dealer.supply))
              first <- dealer.lately
              second <- tries(dealer, 1 to 2)(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              _ <- advance(1.second)
              settled <- store.settle((Supplier = dealer.supply))
              third <- dealer.lately
              after <- store.get(OpenWishes, WishId("1")).map(_.open)
              left <- entries(factory)
              _ <- advance(1.hour)
              later <- store.settle((Supplier = dealer.supply))
              never <- dealer.lately
            yield assertTrue(
              first == books("1", "2"),
              // A second after the first failure, and two after the second
              second == List(1),
              open,
              third == books("1"),
              settled.failed.map(_.failures) == List(3),
              !after,
              left == 0,
              later == Settled(Nil),
              never.isEmpty
            )
      ,
      suite("A row is given up within the call of settle in which its last attempt failed")(
        List(1, 3).flatMap: concurrency =>
          val window = s"with a window of $concurrency"
          List(
            on(s"$window, as the port doesn't answer"): factory =>
              Store[Task](hasty, factory, pausing(concurrency)).use: store =>
                for
                  dealer <- dealer()
                  // Whoever has a place free looks for the next row meanwhile
                  _ <- dealer.answering(_ => Handovers.meanwhile *> ZIO.fail(Closed()))
                  _ <- store.seed(automaton)(wishes("1"))
                  settled <- store.settle((Supplier = dealer.supply))
                  open <- store.get(OpenWishes, WishId("1")).map(_.open)
                  left <- entries(factory)
                yield assertTrue(settled.failed.map(_.failures) == List(1), !open, left == 0),
            on(s"$window, as the process before died with it"): factory =>
              // It takes a while until the crash is counted
              val slow = factory.map: backend =>
                new Forwarding(backend):
                  override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                    live(ZIO.sleep(zio.Duration.fromMillis(50))) *> backend.transaction(body)
              (Store[Task](hasty, factory), Store[Task](hasty, slow, pausing(concurrency))).tupled.use: (dead, store) =>
                for
                  dealer <- dealer()
                  _ <- dead.seed(automaton)(wishes("1"))
                  (settled, open) <- dying(supply => dead.settle((Supplier = supply))):
                    store.settle((Supplier = dealer.supply)) <*> store.get(OpenWishes, WishId("1")).map(_.open)
                  asked <- dealer.lately
                yield assertTrue(classes(settled) == List("Crashed"), !open, asked.isEmpty)
          )
      ),
      suite("An attempt fails that leaves its row as it was")(
        on("as it skips the row"): factory =>
          Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
            for
              dealer <- dealer()
              // Everything is out of print
              _ <- dealer.answering(_ => ZIO.succeed(0))
              _ <- store.seed(automaton)(joined(Joined(alice)), wishes("1"))
              tried <- tried("OrderBooks", factory)
              first <- store.settle((Supplier = dealer.supply))
              after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
            yield assertTrue(
              unmoved(first) == List(Defect.Unmoved(tried, Reaction.Ending.Skipped(requested = true)) -> 1),
              after == List(1, 3),
              !open
            ),
        on("as its command ends in a rejection that the job drops"): factory =>
          Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
            for
              dealer <- dealer()
              // Another wish of hers had the same book ordered already
              _ <- store.seed(automaton)(joined(Joined(alice)), arrival(alice, "1", WishId("2")), wishes("1"))
              tried <- tried("OrderBooks", factory)
              first <- store.settle((Supplier = dealer.supply))
              after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              ending = Reaction.Ending.Dropped(requested = true, "AlreadyOrdered")
            yield assertTrue(unmoved(first) == List(Defect.Unmoved(tried, ending) -> 1), after.take(2) == List(1, 3)),
        on("as its command is accepted without an event"): factory =>
          Store[Task](notes, factory, pausing(job = "NoteWishes")).use: store =>
            for
              dealer <- dealer()
              _ <- dealer.answering(_ => ZIO.succeed(0))
              _ <- store.seed(automaton)(wishes("1"))
              tried <- tried("NoteWishes", factory)
              first <- store.settle((Supplier = dealer.supply))
              after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              ending = Reaction.Ending.Issued(requested = true, emitted = Nil)
            yield assertTrue(unmoved(first) == List(Defect.Unmoved(tried, ending) -> 1), after == List(1), !open),
        on("as its command is accepted with events that the row doesn't show"): factory =>
          Store[Task](notes, factory, pausing(job = "NoteWishes")).use: store =>
            for
              dealer <- dealer()
              _ <- dealer.answering(_ => ZIO.succeed(2))
              _ <- store.seed(automaton)(wishes("1"))
              tried <- tried("NoteWishes", factory)
              first <- store.settle((Supplier = dealer.supply))
              after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              ending = Reaction.Ending.Issued(requested = true, emitted = List("Reminded", "Reminded"))
            yield assertTrue(unmoved(first) == List(Defect.Unmoved(tried, ending) -> 1), after == List(1), !open)
      ),
      suite("A last command that fails is tried again after the longest pause, without asking the port")(
        on("as it is rejected for a reason the job doesn't drop, until it is accepted"): factory =>
          Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
            for
              dealer <- dealer(books("1")*)
              // Bob never joined, so his wish can't be denied either
              _ <- store.seed(automaton)(wishes("1", member = bob))
              position <- head(factory)
              _ <- store.settle((Supplier = dealer.supply))
              _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              last <- advance(2.seconds) *> store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              failures <- List
                .range(1, 10)
                .traverse: second =>
                  advance(1.second) *> store.settle((Supplier = dealer.supply)).map(_.failed.map(second -> _.failures))
                .map(_.flatten)
              _ <- store.seed(automaton)(joined(Joined(bob)))
              settled <- advance(3.seconds) *> store.settle((Supplier = dealer.supply))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              never <- dealer.lately
              row = Tried.Row("OrderBooks", List("1"), position)
              givingUp: Tried.GivingUp = Tried.GivingUp("OrderBooks", List("1"), position)
            yield assertTrue(
              asked == books("1", "1", "1"),
              last.failed.map(failed => failed.tried -> failed.failures) == List(row -> 3, givingUp -> 4),
              last.failed.map(_.cause).lastOption == Some(Defect.Undropped(givingUp, "NoMember")),
              failures == List(4 -> 5, 8 -> 6),
              settled == Settled(Nil),
              !open,
              never.isEmpty
            ),
        on("as it ends in a rejection that the job drops, which leaves the row as it was"): factory =>
          Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks")).use: store =>
            for
              dealer <- dealer(books("1")*)
              _ <- store.seed(automaton)(joined(Joined(alice)), arrival(alice, "1", WishId("2")), wishes("1"))
              position <- head(factory)
              _ <- tries(dealer, 1 to 3)(store.settle((Supplier = dealer.supply)))
              last <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              _ <- dealer.lately
              failures <- List
                .range(1, 10)
                .traverse: second =>
                  advance(1.second) *> store.settle((Supplier = dealer.supply)).map(_.failed.map(second -> _.failures))
                .map(_.flatten)
              never <- dealer.lately
              givingUp: Tried.GivingUp = Tried.GivingUp("OrderBooks", List("1"), position)
              ending = Reaction.Ending.Dropped(requested = false, "AlreadyOrdered")
            yield assertTrue(
              unmoved(last) == List(Defect.Unmoved(givingUp, ending) -> 4),
              failures == List(4 -> 5, 8 -> 6),
              never.isEmpty
            ),
        on("as it throws"): factory =>
          Store[Task](broken, factory).use: store =>
            for
              _ <- store.seed(automaton)(wishes("1"))
              settled <- store.settle((Supplier = (_: BookId) => ZIO.succeed(7)))
              again <- advance(1.hour) *> store.settle((Supplier = (_: BookId) => ZIO.succeed(7)))
              snapped = (settled: Settled) =>
                settled.failed
                  .zip(classes(settled))
                  .collect { case (Settled.Failed(tried, failures), name) =>
                    tried match
                      case Tried.Row("DenySnapped", _, _)      => List(("attempt", failures, name))
                      case Tried.GivingUp("DenySnapped", _, _) => List(("last", failures, name))
                      case _                                   => Nil
                  }
                  .flatten
            yield assertTrue(
              snapped(settled) == List(("attempt", 1, "Unreactable"), ("last", 2, "Unreactable")),
              snapped(again) == List(("last", 3, "Unreactable"))
            )
      ),
      on("settling ends, however short the pauses are, also if the last command fails"): factory =>
        val settings = Store.Settings(jobs =
          Map("OrderBooks" -> Store.Settings.Job(pauses = Store.Settings.Doubling(Duration.Zero, Duration.Zero)))
        )
        Store[Task](WorkingOff.ordering, factory, settings).use: store =>
          for
            dealer <- dealer(books("1")*)
            _ <- store.seed(automaton)(wishes("1", member = bob))
            settled <- List.fill(5)(store.settle((Supplier = dealer.supply))).sequence
            asked <- dealer.lately
          yield assertTrue(
            settled.map(_.failed.map(_.failures)) == List(List(1), List(2), List(3, 4), List(5), List(6)),
            asked == books("1", "1", "1")
          )
      ,
      suite("A row has as many attempts as its job declares")(
        on("however often the store was opened again since"): factory =>
          for
            dealer <- dealer(books("1")*)
            settled = Store[Task](placings, factory, pausing()).use(_.settle((Supplier = dealer.supply)))
            _ <- Store[Task](placings, factory).use(_.seed(automaton)(wishes("1")))
            failed <- List(0.seconds, 1.second, 2.seconds, 1.hour).traverse(advance(_) *> settled.map(_.failed))
            asked <- dealer.lately
          yield assertTrue(failed.map(_.map(_.failures)) == List(List(1), List(2), List(3), Nil), asked.size == 3),
        on("also if the process ends before its last command, which the next one issues without asking the port"):
          factory =>
            for
              exhausted <- exhausting(factory)
              dealer <- dealer()
              (settled, open) <- Store[Task](placings, factory, pausing()).use: store =>
                (store.settle((Supplier = dealer.supply)), store.get(OpenWishes, WishId("1")).map(_.open)).tupled
              asked <- dealer.lately
              left <- entries(factory)
            yield exhausted && assertTrue(settled == Settled(Nil), !open, asked.isEmpty, left == 0)
        ,
        on("and another version of it that declares more goes on with them, with no new version of the application"):
          factory =>
            for
              exhausted <- exhausting(factory)
              dealer <- dealer(books("1")*)
              settings = pausing().copy(handover = Duration.Zero)
              (failed, tenures) <- (
                Store[Task](tireless, factory, settings),
                Store[Task](placings, factory, settings)
              ).tupled
                .use: (tireless, placings) =>
                  for
                    settled <- tireless.settle((Supplier = dealer.supply))
                    // Neither took the store over from the other, so both still write to it
                    written <- List(tireless.seed(automaton)(), placings.seed(automaton)()).sequence.exit
                  yield (settled.failed.map(_.failures), written.isSuccess)
              asked <- dealer.lately
            yield exhausted && assertTrue(failed == List(4), asked == books("1"), tenures)
        ,
        on("and another version of it that declares fewer gives a row up that failed more often, once it is due"):
          factory =>
            for
              dealer <- dealer(books("1")*)
              _ <- Store[Task](tireless, factory, pausing()).use: store =>
                store.seed(automaton)(wishes("1")) *> tries(dealer, 1 to 8)(store.settle((Supplier = dealer.supply)))
              before <- failures(factory)
              _ <- dealer.lately
              (early, settled, open) <- Store[Task](placings, factory, pausing()).use: store =>
                for
                  _ <- advance(3.seconds) *> store.settle((Supplier = dealer.supply))
                  early <- store.get(OpenWishes, WishId("1")).map(_.open)
                  settled <- advance(1.second) *> store.settle((Supplier = dealer.supply))
                  open <- store.get(OpenWishes, WishId("1")).map(_.open)
                yield (early, settled, open)
              asked <- dealer.lately
            yield assertTrue(before == List(4), early, settled == Settled(Nil), !open, asked.isEmpty)
      ),
      suite("A row that an event changed has all its attempts again")(
        on("after some of them failed"): factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              dealer <- dealer(books("1", "better")*)
              _ <- store.seed(automaton)(wishes("1"))
              _ <- tries(dealer, 1 to 2)(store.settle((Supplier = dealer.supply)))
              before <- failures(factory)
              _ <- store.seed(automaton)(wishes("1", book = Some("better")))
              _ <- dealer.lately *> store.settle((Supplier = dealer.supply))
              first <- dealer.lately
              after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
            yield assertTrue(before == List(2), first == books("better"), after == List(1, 3), !open),
        on("while the last one ran, so it isn't given up"): factory =>
          Store[Task](hasty, factory, pausing()).use: store =>
            for
              dealer <- dealer()
              _ <- dealer.answering:
                case BookId("1") => store.seed(automaton)(wishes("1", book = Some("better"))) *> ZIO.fail(Closed())
                case _           => ZIO.succeed(7)
              _ <- store.seed(automaton)(wishes("1"))
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              ordered <- store.get(OpenWishes, WishId("1"))
              left <- entries(factory)
            yield assertTrue(
              settled.failed.map(_.failures) == List(1),
              asked == books("1", "better"),
              ordered.book == BookId("better"),
              left == 0
            ),
        on("if that was an event of the job's own command, which left it due"): factory =>
          Store[Task](renewals, factory, pausing(job = "RenewWishes")).use: store =>
            for
              dealer <- dealer(books("1", "better")*)
              _ <- store.seed(automaton)(wishes("1"))
              first <- store.settle((Supplier = dealer.supply))
              _ <- dealer.failing(books("better")*) *> dealer.lately
              second <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              third <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              denied <- store.get(OpenWishes, WishId("1")).map(!_.open)
            yield assertTrue(
              first.failed.map(_.failures) == List(1),
              // The first book was answered for, so the wish was renewed, and is taken again within the same settling
              asked == books("1", "better"),
              second.failed.map(_.failures) == List(1),
              open,
              third.failed.map(_.failures) == List(2),
              denied
            ),
        on("after all of them failed, if it wasn't given up yet"): factory =>
          for
            exhausted <- exhausting(factory)
            dealer <- dealer(books("better")*)
            settled <- Store[Task](placings, factory, pausing()).use: store =>
              store.seed(automaton)(wishes("1", book = Some("better"))) *> store.settle((Supplier = dealer.supply))
            asked <- dealer.lately
          yield exhausted && assertTrue(settled.failed.map(_.failures) == List(1), asked == books("better"))
      ),
      suite("A crash is a failed attempt")(
        on("so a row that takes the process down each time is given up, also if the last one crashed"): factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory, pausing())).tupled.use: (dead, store) =>
            for
              dealer <- dealer()
              _ <- dead.seed(automaton)(wishes("1"))
              settled <- List(0.seconds, 1.second, 2.seconds).traverse: pause =>
                advance(pause) *>
                  dying(supply => dead.settle((Supplier = supply)))(store.settle((Supplier = dealer.supply)))
              open <- store.get(OpenWishes, WishId("1")).map(_.open)
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(
              settled.map(_.failed.map(_.failures)) == List(List(1), List(2), List(3)),
              settled.flatMap(classes).distinct == List("Crashed"),
              !open,
              asked.isEmpty,
              left == 0
            ),
        on("and so is one that a version still makes as another one takes the store over by force"): factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              reached <- Promise.make[Nothing, Unit]
              replaced <- Promise.make[Nothing, Unit]
              _ <- store.seed(automaton)(wishes("1"))
              slow = (_: BookId) => reached.succeed(()) *> replaced.await *> ZIO.fail(Closed())
              working <- store.settle((Supplier = slow)).exit.fork
              _ <- reached.await
              dealer <- dealer()
              (refused, before, settled, after) <- Store[Task](next, factory, pausing().copy(handover = Duration.Zero))
                .use: next =>
                  for
                    _ <- replaced.succeed(())
                    refused <- working.join
                    before <- failures(factory)
                    settled <- next.settle((Supplier = dealer.supply))
                    after <- tries(dealer, 1 to 2)(next.settle((Supplier = dealer.supply)))
                  yield (refused, before, settled, after)
            yield assertTrue(
              refused.causeOption
                .flatMap(_.failureOption)
                .exists:
                  case _: Defect.Replaced => true
                  case _                  => false
              ,
              // It wrote nothing anymore, not even that the supplier didn't answer
              before.isEmpty,
              classes(settled) == List("Crashed"),
              settled.failed.map(_.failures) == List(1),
              after == List(1)
            ),
        on("and if the last command crashed, it is issued again after the longest pause, without asking the port"):
          factory =>
            for
              exhausted <- exhausting(factory)
              dealer <- dealer()
              reached <- Promise.make[Nothing, Unit]
              (settled, early, open) <- (
                Store[Task](placings, appending(factory, reached), pausing()),
                Store[Task](placings, factory, pausing())
              ).tupled.use: (dead, store) =>
                for
                  working <- dead.settle((Supplier = dealer.supply)).fork
                  settled <- reached.await *> store.settle((Supplier = dealer.supply))
                  _ <- advance(3.seconds) *> store.settle((Supplier = dealer.supply))
                  early <- store.get(OpenWishes, WishId("1")).map(_.open)
                  _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
                  open <- store.get(OpenWishes, WishId("1")).map(_.open)
                  _ <- working.interrupt
                yield (settled, early, open)
              asked <- dealer.lately
            yield exhausted && assertTrue(
              classes(settled) == List("Crashed"),
              settled.failed.map(_.failures) == List(4),
              early,
              !open,
              asked.isEmpty
            )
      ),
      on("a last command that a stop cuts off costs nothing, and the next node issues it at once"): factory =>
        for
          exhausted <- exhausting(factory)
          dealer <- dealer()
          reached <- Promise.make[Nothing, Unit]
          _ <- Store[Task](placings, appending(factory, reached), pausing()).use: store =>
            store.settle((Supplier = dealer.supply)).fork.flatMap(working => reached.await *> working.interrupt)
          left <- failures(factory)
          (settled, open) <- Store[Task](placings, factory, pausing()).use: store =>
            (store.settle((Supplier = dealer.supply)), store.get(OpenWishes, WishId("1")).map(_.open)).tupled
          asked <- dealer.lately
        yield exhausted && assertTrue(left == List(3), settled == Settled(Nil), !open, asked.isEmpty),
      on("a deploy in the middle of a row costs no attempt, and failures and their pauses carry over"): factory =>
        for
          (record, recorded) <- Conformance.recording
          dealer <- dealer(books("1")*)
          reached <- Promise.make[Nothing, Unit]
          // The first wish fails, and the second one is never answered
          supply = (book: BookId) =>
            if book == BookId("1") then dealer.supply(book) else reached.succeed(()) *> ZIO.never
          running <- opened:
            Store[Task](placings, factory, pausing())
              .evalTap(_.seed(automaton)(wishes("1", priority = 2), wishes("2")))
              .flatTap(_.runners((Supplier = supply)))
          _ <- reached.await *> dealer.lately
          (before, settled, first, after) <- Store
            .prepare[Task](next, factory, pausing(), record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                _ <- eventually(recorded.map(_.exists { case Signal.Startup.Waiting(_, _) => true; case _ => false }))
                _ <- running.close
                store <- opening.join
                before <- failures(factory)
                settled <- store.settle((Supplier = dealer.supply))
                first <- dealer.lately
                after <- tries(dealer, 1 to 10)(store.settle((Supplier = dealer.supply)))
              yield (before, settled, first, after)
          signals <- recorded
        yield assertTrue(
          signals.contains(Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true)),
          before == List(1),
          settled == Settled(Nil),
          first == books("2"),
          after == List(1, 3)
        ),
      suite("A signal names the job, the row by its key and its last event, and the class of the error")(
        on("for each attempt that failed, the last of them without a pause, and once the row is given up"): factory =>
          for
            (record, recorded) <- Conformance.recording
            dealer <- dealer(books("1")*)
            position <- Store[Task](placings, factory, pausing(), record).use: store =>
              for
                _ <- store.seed(automaton)(wishes("1"))
                position <- head(factory)
                _ <- tries(dealer, 1 to 11)(store.settle((Supplier = dealer.supply)))
              yield position
            signals <- recorded
            closed = classOf[Closed].getName
          yield assertTrue(
            signals.collect { case signal: Signal.Job => signal } == List(
              Signal.Job.Failed("PlaceOrders", List("1"), position, failures = 1, closed, retryIn = Some(1.second)),
              Signal.Job.Failed("PlaceOrders", List("1"), position, failures = 2, closed, retryIn = Some(2.seconds)),
              Signal.Job.Failed("PlaceOrders", List("1"), position, failures = 3, closed, retryIn = None),
              Signal.Job.GivenUp("PlaceOrders", List("1"), position, failures = 3, closed)
            )
          ),
        on("for a last command that fails, until the row is given up"): factory =>
          for
            (record, recorded) <- Conformance.recording
            dealer <- dealer(books("1")*)
            position <- Store[Task](WorkingOff.ordering, factory, pausing(job = "OrderBooks"), record).use: store =>
              for
                _ <- store.seed(automaton)(wishes("1", member = bob))
                position <- head(factory)
                _ <- tries(dealer, 1 to 8)(store.settle((Supplier = dealer.supply)))
                _ <- store.seed(automaton)(joined(Joined(bob)))
                _ <- advance(4.seconds) *> store.settle((Supplier = dealer.supply))
              yield position
            signals <- recorded
            undropped = classOf[Defect.Undropped].getName
          yield assertTrue(
            signals.collect { case signal: Signal.Job => signal }.drop(3) == List(
              Signal.Job
                .GivingUpFailed("OrderBooks", List("1"), position, failures = 4, undropped, retryIn = 4.seconds),
              Signal.Job
                .GivingUpFailed("OrderBooks", List("1"), position, failures = 5, undropped, retryIn = 4.seconds),
              Signal.Job.GivenUp("OrderBooks", List("1"), position, failures = 5, undropped)
            )
          ),
        on("for a crash and which node it was, and for a row that succeeds after that"): factory =>
          for
            (record, recorded) <- Conformance.recording
            (noting, last) <- Crashes.identified(factory)
            dealer <- dealer()
            (node, position) <- (
              Store[Task](placings, noting),
              Store[Task](placings, factory, pausing(), record)
            ).tupled.use: (dead, store) =>
              for
                _ <- dead.seed(automaton)(wishes("1"))
                position <- head(factory)
                node <- last
                _ <- dying(supply => dead.settle((Supplier = supply)))(store.settle((Supplier = dealer.supply)))
                _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              yield (node, position)
            signals <- recorded
            crashed = classOf[Crashed].getName
          yield assertTrue(
            signals.collect { case signal: Signal.Job => signal } == List(
              Signal.Job.Crashed("PlaceOrders", List("1"), position, node),
              Signal.Job.Failed("PlaceOrders", List("1"), position, failures = 1, crashed, retryIn = Some(1.second)),
              Signal.Job.Recovered("PlaceOrders", List("1"), position, failures = 1)
            )
          ),
        on("for a row that is skipped, and one whose command ends in a rejection that the job drops"): factory =>
          for
            (record, recorded) <- Conformance.recording
            dealer <- dealer()
            _ <- dealer.answering(book => ZIO.succeed(if book == BookId("1") then 0 else 7))
            (position, next) <- Store[Task](WorkingOff.ordering, factory, signals = record).use: store =>
              for
                _ <- store.seed(automaton)(joined(Joined(alice)), arrival(alice, "2", WishId("3")))
                position <- store.seed(automaton)(wishes("1", priority = 2)) *> head(factory)
                next <- store.seed(automaton)(wishes("2")) *> head(factory)
                _ <- store.settle((Supplier = dealer.supply))
              yield (position, next)
            signals <- recorded
            unmoved = classOf[Defect.Unmoved].getName
          yield assertTrue(
            signals.collect { case signal: Signal.Job => signal } == List(
              Signal.Job.Skipped("OrderBooks", List("1"), position),
              Signal.Job.Failed("OrderBooks", List("1"), position, failures = 1, unmoved, retryIn = Some(1.second)),
              Signal.Job.Dropped("OrderBooks", List("2"), next, "AlreadyOrdered"),
              Signal.Job.Failed("OrderBooks", List("2"), next, failures = 1, unmoved, retryIn = Some(1.second))
            )
          ),
        on("for a row that was overtaken as the job gave it up, which it then didn't"): factory =>
          Store[Task](WorkingOff.ordering, factory).use: other =>
            for
              (record, recorded) <- Conformance.recording
              dealer <- dealer(books("1")*)
              // The supplier's order arrives after all
              overtaking = givingUp(factory)(other.seed(automaton)(arrival(alice, "1", WishId("1"))))
              _ <- other.seed(automaton)(joined(Joined(alice)), wishes("1"))
              position <- head(factory)
              settled <- Store[Task](WorkingOff.ordering, overtaking, pausing(job = "OrderBooks"), record).use: store =>
                tries(dealer, 1 to 3)(store.settle((Supplier = dealer.supply))) *> advance(1.second) *>
                  store.settle((Supplier = dealer.supply))
              signals <- recorded
            yield assertTrue(
              settled.failed.map(_.failures) == List(3),
              signals.collect { case signal: Signal.Job => signal }.drop(3) == List(
                Signal.Job.Dropped("OrderBooks", List("1"), position, "AlreadyOrdered"),
                Signal.Job.Recovered("OrderBooks", List("1"), position, failures = 3)
              )
            )
      ),
      suite("A port that asks to be left alone")(
        on("costs a row no attempt, however often it does, and also after some that failed"): factory =>
          for
            dealer <- dealer(books("1")*)
            settled = Store[Task](placings, factory, pausing()).use(_.settle((Supplier = dealer.supply)))
            _ <- Store[Task](placings, factory).use(_.seed(automaton)(wishes("1")))
            _ <- settled *> advance(1.second) *> settled
            _ <- dealer.answering(_ => ZIO.fail(Port.NotNow()))
            refused <- List(2.seconds, 1.minute, 2.minutes, 4.minutes).traverse(advance(_) *> settled.map(_.failed))
            before <- failures(factory)
            _ <- dealer.failing(books("1")*) *> dealer.lately
            last <- advance(8.minutes) *> settled
            asked <- dealer.lately
            left <- entries(factory)
          yield assertTrue(
            refused.flatten.isEmpty,
            before == List(2),
            last.failed.map(_.failures) == List(3),
            asked == books("1"),
            left == 0
          ),
        on("holds up what the job has to give up as well, until the pause is over, also in the next process"):
          factory =>
            for
              dealer <- dealer(books("1")*)
              paused = factory.backend.use(_.registry).map(_.get(runner).exists(_.pause.isDefined))
              reached <- Promise.make[Nothing, Unit]
              _ <- Store[Task](hasty, factory, pausing(concurrency = 2)).use: store =>
                dealer.answering:
                  // The first wish fails only once the supplier asked to be left alone for the second one, and no call
                  // for it would be made anymore by then
                  case BookId("1") => reached.succeed(()) *> eventually(paused) *> ZIO.fail(Closed())
                  case _           => reached.await *> ZIO.fail(Port.NotNow(Some(after(1.minute))))
                *> store.seed(automaton)(wishes("1"), wishes("2")) *> store.settle((Supplier = dealer.supply))
              before <- failures(factory)
              _ <- dealer.lately *> dealer.failing()
              (early, settled, open) <- Store[Task](hasty, factory, pausing()).use: store =>
                for
                  _ <- advance(59.seconds) *> store.settle((Supplier = dealer.supply))
                  early <- store.get(OpenWishes, WishId("1")).map(_.open)
                  settled <- advance(1.second) *> store.settle((Supplier = dealer.supply))
                  open <- store.count(OpenWishes.byUrgency)((true, after(1.minute)))
                yield (early, settled, open)
              asked <- dealer.lately
            yield assertTrue(before == List(1), early, settled == Settled(Nil), open == 0L, asked == books("2"))
      )
    ) @@ TestAspect.timeout(limit)
