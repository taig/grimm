package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.Wishing
import io.taig.grimm.Wishing.*
import io.taig.grimm.command
import io.taig.grimm.fresh
import io.taig.grimm.job
import io.taig.grimm.rejection
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Handovers.limit
import io.taig.grimm.scenario.SettingAside.Outages
import io.taig.grimm.scenario.SettingAside.advance
import io.taig.grimm.scenario.SettingAside.books
import io.taig.grimm.scenario.SettingAside.classes
import io.taig.grimm.scenario.WishingScenarios.alice
import io.taig.grimm.scenario.WishingScenarios.bob
import io.taig.grimm.scenario.WishingScenarios.wishing
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Crashed
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Store
import io.taig.grimm.store.Tried
import io.taig.grimm.store.Unanswered
import io.taig.otter.component.JsonComponent.uuid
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
import scala.compiletime.testing.typeCheckErrors
import scala.concurrent.duration.*

/** The part of the conformance suite about how a store works off the rows of its jobs (ADR 0071): which one it takes
  * next, and when, what of it runs at once, and what becomes of one that fails. The node's clock is the test's, which
  * stands still unless a test moves it.
  */
object WorkingOff:
  val Rewished = rejection("Rewished")

  /** Orders the book of a wish, unless the member wishes for another one by now. */
  val placing = command[Order]("Place")
    .reads(input => (wish = Wishes.of(input.wish)))
    .emits(ordered)
    .rejects(Rewished)
    .supplies((id = fresh(uuid)))
    .decide: (input, state, supplied, _) =>
      Either.cond(
        state.wish.book == input.book,
        Accept(List(ordered(Ordered(supplied.id, input.wish, input.member, input.book, input.number))), ()),
        Rewished
      )

  /** Denies a wish, whoever made it. */
  val refusing = command[Denial]("Refuse")
    .emits(denied)
    .supplies((id = fresh(uuid)))
    .decide((input, _, supplied, _) => Right(Accept(List(denied(Denied(supplied.id, input.wish))), ())))

  /** Asks the supplier for the book of every wish, the most urgent one first. How often is yet to be declared. */
  private val ordersPlaced = job("PlaceOrders")
    .takes(OpenWishes.byUrgency)(true)
    .calls(Supplier)((row, _) => Some(row.state.book))
    .issues(placing)((row, _, number) => Some(Order(row.key, row.state.member, row.state.book, number)))
    .drops(Rewished)

  val placeOrders = ordersPlaced
    .givesUp(attempts = 3)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  val placings = EventModel("Wishing")(
    events,
    constraints = EmptyTuple,
    commands = (placing, refusing),
    readModels = OpenWishes,
    automations = EmptyTuple,
    jobs = placeOrders
  )

  /** The same job, which gives a row up as soon as it fails. */
  val hasty = EventModel("Wishing")(
    events,
    EmptyTuple,
    (placing, refusing),
    OpenWishes,
    EmptyTuple,
    ordersPlaced
      .givesUp(attempts = 1)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
      .metadata(_ => automaton)
  )

  /** The same job, which tries a row ten times. */
  val tireless = EventModel("Wishing")(
    events,
    EmptyTuple,
    (placing, refusing),
    OpenWishes,
    EmptyTuple,
    ordersPlaced
      .givesUp(attempts = 10)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
      .metadata(_ => automaton)
  )

  /** The wishes without the job, as a deploy before it or after it declares them. */
  val idle =
    EventModel("Wishing")(events, EmptyTuple, commands = (placing, refusing), readModels = OpenWishes, EmptyTuple)

  /** The job as another version declares it, which takes the wishes that aren't open anymore. */
  val reopening = EventModel("Wishing")(
    events,
    constraints = EmptyTuple,
    commands = (placing, refusing),
    readModels = OpenWishes,
    automations = EmptyTuple,
    jobs = job("PlaceOrders")
      .takes(OpenWishes.byUrgency)(false)
      .calls(Supplier)((row, _) => Some(row.state.book))
      .issues(placing)((_, _, _) => None)
      .givesUp(attempts = 3)(refusing)((row, _) => Denial(row.key, row.state.member, row.state.book))
      .metadata(_ => automaton)
  )

  /** The fixture's job that orders books alone, which skips the wish for one that is out of print. */
  val ordering =
    EventModel("Wishing")(events, EmptyTuple, (Wishing.ordering, denying), OpenWishes, EmptyTuple, orderBooks)

  val runner: RunnerId.Job = RunnerId.Job("PlaceOrders")

  /** Settings that run `job` with a window of `concurrency` rows, and pause from a second up to four. */
  def pausing(concurrency: Int = 1, enabled: Boolean = true, job: String = "PlaceOrders"): Store.Settings =
    Store.Settings(jobs =
      Map(
        job -> Store.Settings
          .Job(concurrency, enabled, pauses = Store.Settings.Doubling(initial = 1.second, limit = 4.seconds))
      )
    )

  /** What the supplier's handler raises while it is broken. */
  final class Closed extends RuntimeException("The supplier is closed")

  /** A supplier that answers by then as `answers` says, and records what it was asked for in `asked`. */
  final class Dealer(asked: Ref[List[BookId]], answers: Ref[BookId => Task[Int]]):
    val supply: BookId => Task[Int] = book => asked.update(_ :+ book) *> answers.get.flatMap(_(book))

    /** Answers each request as `answer` does from now on. */
    def answering(answer: BookId => Task[Int]): Task[Unit] = answers.set(answer)

    /** Answers from now on for every book but those among `broken`. */
    def failing(broken: BookId*): Task[Unit] =
      answering(book => if broken.contains(book) then ZIO.fail(Closed()) else ZIO.succeed(7))

    /** The books it was asked for since this was asked last. */
    val lately: Task[List[BookId]] = asked.getAndSet(Nil)

  /** A supplier that answers for every book but those among `broken`. */
  def dealer(broken: BookId*): Task[Dealer] =
    (Ref.make(List.empty[BookId]), Ref.make[BookId => Task[Int]](_ => ZIO.succeed(7)))
      .mapN(Dealer(_, _))
      .tap(_.failing(broken*))

  /** Alice's wish named `wish` for the book `book`, due from the start of the test's clock on. */
  def wishes(
      wish: String,
      priority: Int = 1,
      due: Instant = Instant.EPOCH,
      member: MemberId = alice,
      book: Option[String] = None
  ) = wishing(WishId(wish), member, book.getOrElse(wish), due, priority)

  /** The time `duration` after the test began, as its clock starts there. */
  def after(duration: FiniteDuration): Instant = Instant.EPOCH.plusNanos(duration.toNanos)

  /** What the job has written down, in the database that `factory` opens, of rows it isn't done with. */
  def entries(factory: Backend.Factory[Task]): Task[Int] =
    factory.backend.use(_.entries(runner, limit = None)).map(_.size)

  /** The position of the last event in the database that `factory` opens. */
  def head(factory: Backend.Factory[Task]): Task[Position] = factory.backend.use(_.head)

  /** What `body` finds while `settle` works on a row and never comes back from the supplier. That is all another node
    * sees of a process that died: nothing it holds is given back.
    */
  def dying[A](settle: (BookId => Task[Int]) => Task[Any])(body: Task[A]): Task[A] =
    for
      reached <- Promise.make[Nothing, Unit]
      working <- settle(_ => reached.succeed(()) *> ZIO.never).fork
      _ <- reached.await
      result <- body
      _ <- working.interrupt
    yield result

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Working off")(
      on("settling works off every row that is due, the most urgent first, and takes each off the list"): factory =>
        Store[Task](placings, factory).use: store =>
          for
            dealer <- dealer()
            _ <- store.seed(automaton)(wishes("1"), wishes("2", priority = 3), wishes("3", priority = 2))
            settled <- store.settle((Supplier = dealer.supply))
            asked <- dealer.lately
            open <- store.count(OpenWishes.byUrgency)((true, Instant.EPOCH))
          yield assertTrue(settled == Settled(Nil), asked == books("2", "3", "1"), open == 0),
      on("what is most urgent comes next, also if it was asked for after a thousand others"): factory =>
        Store[Task](placings, factory).use: store =>
          for
            dealer <- dealer()
            reached <- Promise.make[Nothing, Unit]
            _ <- dealer.answering:
              case BookId("0001")   => store.seed(automaton)(wishes("urgent", priority = 2)).as(7)
              case BookId("urgent") => ZIO.succeed(7)
              case _                => reached.succeed(()) *> ZIO.never
            _ <- store.seed(automaton)(List.range(1, 1001).map(wish => wishes(f"$wish%04d"))*)
            settling <- store.settle((Supplier = dealer.supply)).fork
            _ <- reached.await *> settling.interrupt
            asked <- dealer.lately
          yield assertTrue(asked == books("0001", "urgent", "0002")),
      on("a row isn't taken before it is due, however urgent, and is once it is"): factory =>
        Store[Task](placings, factory).use: store =>
          for
            dealer <- dealer()
            _ <- store.seed(automaton)(wishes("1"), wishes("2", priority = 9, due = after(1.hour)))
            _ <- store.settle((Supplier = dealer.supply))
            first <- dealer.lately
            _ <- advance(1.hour - 1.microsecond) *> store.settle((Supplier = dealer.supply))
            early <- dealer.lately
            _ <- advance(1.microsecond) *> store.settle((Supplier = dealer.supply))
            due <- dealer.lately
          yield assertTrue(first == books("1"), early.isEmpty, due == books("2")),
      suite("Several rows at once")(
        List(1, 3, 20).map: concurrency =>
          on(s"with a window of $concurrency, no row is worked on twice at once, nor more rows than that"): factory =>
            Store[Task](placings, factory, pausing(concurrency)).use: store =>
              val names = List.range(1, 13).map(_.toString)
              val atOnce = concurrency.min(names.size)
              for
                dealer <- dealer()
                running <- Ref.make(List.empty[BookId])
                seen <- Ref.make(List.empty[List[BookId]])
                // Whoever is asked waits until the window is full, which it only ever is if that many run at once
                full <- Promise.make[Nothing, Unit]
                _ <- dealer.answering: book =>
                  ZIO.acquireReleaseWith(
                    running
                      .updateAndGet(_ :+ book)
                      .tap(running => seen.update(_ :+ running) *> full.succeed(()).when(running.sizeIs >= atOnce))
                  )(_ => running.update(_.diff(List(book))))(_ => full.await *> ZIO.yieldNow.repeatN(20).as(7))
                _ <- store.seed(automaton)(names.map(wishes(_))*)
                settled <- store.settle((Supplier = dealer.supply))
                asked <- dealer.lately
                seen <- seen.get
              yield assertTrue(
                settled == Settled(Nil),
                asked.toSet == books(names*).toSet,
                asked.size == names.size,
                seen.forall(running => running.distinct == running),
                seen.map(_.size).max == atOnce
              )
      ),
      on("a row that changed while it was worked on is left alone until then, and taken again if it is still open"):
        factory =>
          Store[Task](placings, factory, pausing(concurrency = 3)).use: store =>
            for
              dealer <- dealer()
              others <- Promise.make[Nothing, Unit]
              running <- Ref.make(Set.empty[BookId])
              together <- Ref.make(false)
              _ <- dealer.answering:
                case book @ BookId("1") =>
                  // She wishes for another book meanwhile, and there is room in the window to work on that
                  running.update(_ + book) *>
                    store.seed(automaton)(wishes("1", priority = 9, book = Some("better"))) *>
                    others.await *> ZIO.yieldNow.repeatN(50) *> running.update(_ - book).as(7)
                case BookId("better") =>
                  running.get.flatMap(running => together.set(running.nonEmpty)).as(7)
                case _ => others.succeed(()).as(7)
              _ <- store.seed(automaton)(wishes("1", priority = 2), wishes("2"), wishes("3"))
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              together <- together.get
              wish <- store.get(OpenWishes, WishId("1"))
              left <- entries(factory)
            yield assertTrue(
              settled == Settled(Nil),
              asked.count(_ == BookId("1")) == 1,
              asked.count(_ == BookId("better")) == 1,
              asked.size == 4,
              !together,
              wish.book == BookId("better"),
              !wish.open,
              left == 0
            )
      ,
      suite("A row that fails holds up no other, and nothing else that it could have been is said of it")(
        on("as its port doesn't answer"): factory =>
          Store[Task](placings, factory).use: store =>
            for
              dealer <- dealer(BookId("1"))
              _ <- store.seed(automaton)(wishes("1", priority = 2))
              position <- head(factory)
              _ <- store.seed(automaton)(wishes("2"), wishes("3"))
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              tried = Tried.Row("PlaceOrders", List("1"), position)
            yield assertTrue(
              asked == books("1", "2", "3"),
              settled == Settled(List(Settled.Failed(tried, failures = 1)(Closed()))),
              settled.failed.map(_.cause) match
                case List(unanswered @ Unanswered(`tried`, "Supplier")) =>
                  unanswered.cause match
                    case _: Closed => true
                    case _         => false
                case _ => false
            ),
        on("as its command is rejected for a reason the job doesn't drop"): factory =>
          Store[Task](ordering, factory).use: store =>
            for
              dealer <- dealer()
              // Bob never joined, so every order for him is refused
              _ <- store.seed(automaton)(joined(Joined(alice)))
              _ <- store.seed(automaton)(wishes("1", priority = 2, member = bob), wishes("2"))
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              open <- store.get(OpenWishes, WishId("2")).map(_.open)
            yield assertTrue(asked == books("1", "2"), classes(settled) == List("Undropped"), !open),
        on("as the job or its command throws, which fails every row of either"): factory =>
          Store[Task](broken, factory).use: store =>
            for
              _ <- store.seed(automaton)(wishes("1"), wishes("2"))
              settled <- store.settle((Supplier = (_: BookId) => ZIO.succeed(7)))
              attempts = settled.copy(failed = settled.failed.filter(_.failures == 1))
            yield assertTrue(
              attempts.failed.map(_.tried).collect { case Tried.Row(job, key, _) => job -> key } ==
                List("OrderBroken", "DenySnapped").flatMap(job => List(job -> List("1"), job -> List("2"))),
              classes(attempts).distinct == List("Unreactable")
            )
      ),
      on("a row that fails is tried again after pauses that grow up to their limit, and is done once it succeeds"):
        factory =>
          Store[Task](tireless, factory, pausing()).use: store =>
            for
              dealer <- dealer(BookId("1"))
              _ <- store.seed(automaton)(wishes("1"))
              _ <- store.settle((Supplier = dealer.supply))
              _ <- dealer.lately
              // Settles at each of the twelve seconds that follow, and says at which of them the supplier was asked
              seconds <- List
                .range(1, 13)
                .traverse: second =>
                  advance(1.second) *> store.settle((Supplier = dealer.supply)) *> dealer.lately.map(_.as(second))
                .map(_.flatten)
              _ <- dealer.failing()
              _ <- advance(4.seconds) *> store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              left <- entries(factory)
              _ <- advance(1.hour) *> store.settle((Supplier = dealer.supply))
              later <- dealer.lately
            yield assertTrue(
              // A second after the first failure, two after the second, and four after each later one
              seconds == List(1, 3, 7, 11),
              asked == books("1"),
              left == 0,
              later.isEmpty
            )
      ,
      on("a row that failed is taken by its urgency once its pause is over, and keeps its failures with the store"):
        factory =>
          for
            dealer <- dealer(BookId("2"))
            _ <- Store[Task](placings, factory, pausing()).use: store =>
              store.seed(automaton)(wishes("2", priority = 2)) *> store.settle((Supplier = dealer.supply))
            _ <- dealer.lately
            settled <- Store[Task](placings, factory, pausing()).use: store =>
              store.seed(automaton)(wishes("1"), wishes("3", priority = 3)) *> advance(1.second) *>
                store.settle((Supplier = dealer.supply))
            asked <- dealer.lately
          yield assertTrue(asked == books("3", "2", "1"), settled.failed.map(_.failures) == List(2))
      ,
      on("a row that an event changed is tried at once, however long it was to wait, and its failures start over"):
        factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              dealer <- dealer(books("1", "better")*)
              _ <- store.seed(automaton)(wishes("1"))
              _ <- store.settle((Supplier = dealer.supply))
              _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              _ <- dealer.lately
              _ <- store.seed(automaton)(wishes("1", book = Some("better")))
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
            yield assertTrue(asked == books("better"), settled.failed.map(_.failures) == List(1))
      ,
      on("settling tries no row twice as it is, whatever its command left it as, and however short the pauses are"):
        factory =>
          val settings = Store.Settings(jobs =
            Map("OrderBooks" -> Store.Settings.Job(pauses = Store.Settings.Doubling(Duration.Zero, Duration.Zero)))
          )
          Store[Task](ordering, factory, settings).use: store =>
            for
              dealer <- dealer()
              // The first two are out of print, which the job skips, so they stay due
              _ <- dealer.answering:
                case BookId("1" | "2") => ZIO.succeed(0)
                case BookId("3")       => ZIO.fail(Closed())
                case _                 => ZIO.succeed(7)
              _ <- store.seed(automaton)(joined(Joined(alice)))
              _ <- store.seed(automaton)(
                wishes("1", priority = 5),
                wishes("2", priority = 4),
                wishes("3", priority = 3),
                wishes("4", priority = 2)
              )
              settled <- store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              _ <- store.settle((Supplier = dealer.supply))
              again <- dealer.lately
            yield assertTrue(
              asked == books("1", "2", "3", "4"),
              settled.failed.map(_.failures) == List(1, 1, 1),
              again == books("1", "2", "3")
            )
      ,
      test("the runners and settling compile only once every port of a job is bound to a handler"):
        val bound = typeCheckErrors("""
          import io.taig.grimm.Wishing.*
          import io.taig.grimm.scenario.WorkingOff.*
          def run(store: io.taig.grimm.store.Store[zio.Task, placings.type], supply: Supplier.Handler[zio.Task]) =
            (store.runners((Supplier = supply)), store.settle((Supplier = supply)))
        """)
        val unbound = typeCheckErrors("""
          import io.taig.grimm.scenario.WorkingOff.*
          def run(store: io.taig.grimm.store.Store[zio.Task, placings.type]) = store.runners
        """)
        val unsettled = typeCheckErrors("""
          import io.taig.grimm.scenario.WorkingOff.*
          def run(store: io.taig.grimm.store.Store[zio.Task, placings.type]) = store.settle
        """)
        val misnamed = typeCheckErrors("""
          import io.taig.grimm.Wishing.*
          import io.taig.grimm.scenario.WorkingOff.*
          def run(store: io.taig.grimm.store.Store[zio.Task, placings.type], supply: Supplier.Handler[zio.Task]) =
            store.settle((Dealer = supply))
        """)
        assertTrue(
          bound.isEmpty,
          unbound.exists(_.message.contains("which nothing binds")),
          unsettled.exists(_.message.contains("which nothing binds")),
          misnamed.exists(_.message.contains("The port (\"Supplier\" : String) isn't bound"))
        )
      ,
      on("a store refuses settings that give a job a window of no row"): factory =>
        Store[Task](placings, factory, pausing(concurrency = 0)).use_.either.map: refused =>
          assertTrue(refused == Left(Defect.Windowless(runner, 0))),
      on("a job switched off takes nothing, and once it is on goes on with what is open and what it knows of it"):
        factory =>
          for
            dealer <- dealer(BookId("1"))
            _ <- Store[Task](placings, factory, pausing()).use: store =>
              store.seed(automaton)(wishes("1", priority = 2)) *> store.settle((Supplier = dealer.supply))
            _ <- dealer.lately
            settled <- Store[Task](placings, factory, pausing(enabled = false)).use: store =>
              store.seed(automaton)(wishes("2")) *> advance(1.second) *> store.settle((Supplier = dealer.supply))
            off <- dealer.lately
            on <- Store[Task](placings, factory, pausing()).use(_.settle((Supplier = dealer.supply)))
            asked <- dealer.lately
          yield assertTrue(
            settled == Settled(Nil),
            off.isEmpty,
            asked == books("1", "2"),
            on.failed.map(_.failures) == List(2)
          )
      ,
      on("a new job works off what was open before it was declared"): factory =>
        for
          dealer <- dealer()
          _ <- Store[Task](idle, factory).use(_.seed(automaton)(wishes("1"), wishes("2")))
          _ <- Store[Task](placings, factory).use(_.settle((Supplier = dealer.supply)))
          asked <- dealer.lately
        yield assertTrue(asked == books("1", "2")),
      on("what a job knows of its rows goes once it isn't declared anymore, as does that it pauses"): factory =>
        for
          dealer <- dealer(BookId("1"))
          _ <- Store[Task](placings, factory).use: store =>
            store.seed(automaton)(wishes("1", priority = 2)) *> store.settle((Supplier = dealer.supply)) *>
              dealer.answering(_ => ZIO.fail(Port.NotNow())) *> store.seed(automaton)(wishes("2")) *>
              store.settle((Supplier = dealer.supply))
          before <- entries(factory)
          _ <- Store[Task](idle, factory).use_
          left <- entries(factory)
          _ <- dealer.lately *> dealer.failing()
          _ <- Store[Task](placings, factory).use(_.settle((Supplier = dealer.supply)))
          asked <- dealer.lately
        yield assertTrue(before == 1, left == 0, asked == books("1", "2")),
      on("two nodes that declare different jobs don't share a store"): factory =>
        Store[Task](idle, factory).use: store =>
          for
            _ <- store.seed(automaton)(wishes("1"))
            refused <- Store[Task](placings, factory, Store.Settings(handover = Duration.Zero)).use: _ =>
              store.seed(automaton)(wishes("2")).either
          yield assertTrue(refused match
            case Left(_: Defect.Replaced) => true
            case _                        => false),
      on("once a thousand rows are done, some of which failed before, nothing is left of them"): factory =>
        Store[Task](placings, factory, pausing(concurrency = 8)).use: store =>
          val names = List.range(0, 1_000).map(_.toString)
          for
            dealer <- dealer(books(names.filter(_.endsWith("7"))*)*)
            _ <- store.seed(automaton)(names.map(wishes(_))*)
            failed <- store.settle((Supplier = dealer.supply)).map(_.failed.size)
            waiting <- entries(factory)
            _ <- dealer.failing() *> advance(1.second) *> store.settle((Supplier = dealer.supply))
            left <- entries(factory)
            asked <- dealer.lately
          yield assertTrue(failed == 100, waiting == 100, left == 0, asked.size == 1_100)
      ,
      on("nothing is left of a row that failed and that something else took off the list, once it would be due"):
        factory =>
          Store[Task](placings, factory, pausing()).use: store =>
            for
              dealer <- dealer(books("1", "2")*)
              _ <- store.seed(automaton)(wishes("1"), wishes("2"))
              _ <- store.settle((Supplier = dealer.supply))
              _ <- dealer.lately
              _ <- store.execute(refusing)(Denial(WishId("1"), alice, BookId("1")), automaton)
              _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(asked == books("2"), left == 1)
      ,
      on("a port that asks to be left alone pauses the job, which takes no other row, and costs the row nothing"):
        factory =>
          for
            dealer <- dealer()
            _ <- dealer.answering(_ => ZIO.fail(Port.NotNow(Some(after(10.seconds)))))
            (paused, left) <- Store[Task](placings, factory, pausing()).use: store =>
              store.seed(automaton)(wishes("1", priority = 2), wishes("2")) *>
                (store.settle((Supplier = dealer.supply)), entries(factory)).tupled
            refused <- dealer.lately
            _ <- dealer.failing(BookId("1"))
            (early, settled) <- Store[Task](placings, factory, pausing()).use: store =>
              for
                _ <- advance(9.seconds) *> store.settle((Supplier = dealer.supply))
                early <- dealer.lately
                settled <- advance(1.second) *> store.settle((Supplier = dealer.supply))
              yield (early, settled)
            asked <- dealer.lately
          yield assertTrue(
            paused == Settled(failed = Nil, paused = List(Settled.Paused(runner, after(10.seconds)))),
            // It was never tried, as far as anybody is to know
            left == 0,
            refused == books("1"),
            early.isEmpty,
            asked == books("1", "2"),
            settled.failed.map(_.failures) == List(1)
          )
      ,
      suite("A row whose process died while it was worked on")(
        on("failed once, and is tried again after its pause"): factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory, pausing())).tupled.use: (dead, store) =>
            for
              dealer <- dealer()
              _ <- dead.seed(automaton)(wishes("1", priority = 2), wishes("2"))
              (settled, first, again) <- dying(supply => dead.settle((Supplier = supply))):
                for
                  settled <- store.settle((Supplier = dealer.supply))
                  first <- dealer.lately
                  _ <- advance(1.second) *> store.settle((Supplier = dealer.supply))
                  again <- dealer.lately
                yield (settled, first, again)
            yield assertTrue(
              settled.failed.map(failed => failed.failures -> failed.cause) match
                case List((1, Crashed(`runner`, _))) => true
                case _                               => false
              ,
              first == books("2"),
              again == books("1")
            ),
        on("is taken at once if an event changed it since, and failed nothing"): factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory, pausing())).tupled.use: (dead, store) =>
            for
              dealer <- dealer()
              _ <- dead.seed(automaton)(wishes("1"))
              settled <- dying(supply => dead.settle((Supplier = supply))):
                store.seed(automaton)(wishes("1", book = Some("better"))) *> store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(settled == Settled(Nil), asked == books("better"), left == 0),
        on("leaves nothing behind once something else took it off the list"): factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory, pausing())).tupled.use: (dead, store) =>
            for
              dealer <- dealer()
              _ <- dead.seed(automaton)(wishes("1"))
              settled <- dying(supply => dead.settle((Supplier = supply))):
                store.execute(refusing)(Denial(WishId("1"), alice, BookId("1")), automaton) *>
                  store.settle((Supplier = dealer.supply))
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(settled == Settled(Nil), asked.isEmpty, left == 0),
        on("is still known to have run there by a node that is done with the row as it was before"): factory =>
          (Store[Task](placings, factory), Store[Task](placings, factory)).tupled.use: (slow, dead) =>
            for
              reached <- Promise.make[Nothing, Unit]
              answer <- Promise.make[Nothing, Unit]
              _ <- slow.seed(automaton)(wishes("1"))
              working <- slow.settle((Supplier = (_: BookId) => reached.succeed(()) *> answer.await.as(7))).fork
              _ <- reached.await *> slow.seed(automaton)(wishes("1", book = Some("better")))
              settled <- dying(supply => dead.settle((Supplier = supply)))(answer.succeed(()) *> working.join)
            yield assertTrue(classes(settled) == List("Crashed"), settled.failed.map(_.failures) == List(1))
      ),
      on("a row that the node works on that runs the runners is left alone by one that settles meanwhile"): factory =>
        (Store[Task](placings, factory), Store[Task](placings, factory)).tupled.use: (running, store) =>
          for
            dealer <- dealer()
            reached <- Promise.make[Nothing, Unit]
            _ <- store.seed(automaton)(wishes("1", priority = 2), wishes("2"))
            settled <- running
              .runners((Supplier = (_: BookId) => reached.succeed(()) *> ZIO.never))
              .surround(reached.await *> store.settle((Supplier = dealer.supply)))
            asked <- dealer.lately
          yield assertTrue(settled == Settled(Nil), asked == books("2")),
      on("a row that a stop cuts off is as if it had never been taken, and the next node takes it at once"): factory =>
        for
          dealer <- dealer(BookId("1"))
          _ <- Store[Task](placings, factory).use: store =>
            store.seed(automaton)(wishes("1")) *> dying(supply => store.settle((Supplier = supply)))(ZIO.unit)
          left <- entries(factory)
          settled <- Store[Task](placings, factory).use(_.settle((Supplier = dealer.supply)))
        yield assertTrue(left == 0, settled.failed.map(_.failures) == List(1)),
      suite("A row that something happens to just as it is taken, after the list was read")(
        on("isn't taken again if another node worked it off"): factory =>
          Store[Task](placings, factory).use: other =>
            for
              dealer <- dealer()
              _ <- other.seed(automaton)(wishes("1", priority = 2), wishes("2"))
              late = afterwards(factory)(other.settle((Supplier = dealer.supply)).unit)
              settled <- Store[Task](placings, late).use(_.settle((Supplier = dealer.supply)))
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(settled == Settled(Nil), asked == books("1", "2"), left == 0),
        on("is worked on as an event left it that changed it"): factory =>
          Store[Task](placings, factory).use: other =>
            for
              dealer <- dealer()
              _ <- other.seed(automaton)(wishes("1"))
              late = afterwards(factory)(other.seed(automaton)(wishes("1", book = Some("better"))))
              settled <- Store[Task](placings, late).use(_.settle((Supplier = dealer.supply)))
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(settled == Settled(Nil), asked == books("better"), left == 0)
      ),
      suite("A store that fails fails no row, and none is left out once it is back, if it fails")(
        (Outages.all ++ List(unread, unchecked, unanswered)).map: (name, failing) =>
          on(name): factory =>
            for
              down <- Ref.make(false)
              dealer <- dealer()
              outcome <- Store[Task](placings, factory.map(failing(_, down.get)), pausing()).use: store =>
                for
                  _ <- store.seed(automaton)(wishes("1"), wishes("2"))
                  _ <- down.set(true)
                  failed <- store.settle((Supplier = dealer.supply)).exit
                  _ <- down.set(false)
                  settled <- store.settle((Supplier = dealer.supply))
                  open <- store.count(OpenWishes.byUrgency)((true, Instant.EPOCH))
                yield (failed.isFailure, settled, open)
              asked <- dealer.lately
              left <- entries(factory)
            yield assertTrue(outcome == (true, Settled(Nil), 0L), asked.toSet == books("1", "2").toSet, left == 0)
      )
    ) @@ TestAspect.timeout(limit)

  /** What `factory` opens, except that `happening` happens right after the rows were read that a job may take, once. */
  private def afterwards(factory: Backend.Factory[Task])(happening: Task[Unit]): Backend.Factory[Task] =
    val happened = java.util.concurrent.atomic.AtomicBoolean(false)
    factory.map: backend =>
      new Forwarding(backend):
        override def startable(
            id: ReadModel.Id,
            lookup: String,
            arguments: List[Option[io.circe.Json]],
            runner: RunnerId,
            at: Instant,
            limit: Int
        ) = backend.startable(id, lookup, arguments, runner, at, limit) <*
          happening.unless(happened.getAndSet(true))

  private val unread: (String, Outages.Outage) = "as the rows are read that it may take" -> ((backend, down) =>
    new Forwarding(backend):
      override def startable(
          id: ReadModel.Id,
          lookup: String,
          arguments: List[Option[io.circe.Json]],
          runner: RunnerId,
          at: Instant,
          limit: Int
      ) = Outages.unless(down)(backend.startable(id, lookup, arguments, runner, at, limit))
  )

  private val unanswered: (String, Outages.Outage) = "as it is asked whether a row moved, once its command ended" ->
    ((backend, down) =>
      new Forwarding(backend):
        override def rows(id: ReadModel.Id, keys: List[List[String]]) = Outages.unless(down)(backend.rows(id, keys))
    )

  private val unchecked: (String, Outages.Outage) = "as a row is read again once its start is written" ->
    ((backend, down) =>
      new Forwarding(backend):
        override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
          backend.transaction: transaction =>
            body:
              new Forwarding.Transaction(transaction):
                override def rows(selections: NonEmptyList[(Backend.ReadModel, List[List[String]])]) =
                  Outages.unless(down)(transaction.rows(selections))
    )
