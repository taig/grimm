package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.Member
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Inline
import io.taig.grimm.Noticing
import io.taig.grimm.Noticing.*
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction
import io.taig.grimm.automation
import io.taig.grimm.command
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Automations.noticeOf
import io.taig.grimm.scenario.Automations.noticesIn
import io.taig.grimm.scenario.Automations.stored
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.scenario.Ports.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.Tried
import io.taig.grimm.store.Unanswered
import io.taig.otter.component.JsonComponent.int
import zio.Promise
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestClock
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about the events an automation sets aside (ADR 0065): what sets one aside, that
  * the automation goes on, when it is tried again, and what of that outlives a store. The node's clock is the test's,
  * which stands still unless a test moves it.
  */
object SettingAside:
  /** The book whose loan fails, whatever fails it. */
  val cursed: BookId = BookId("1")

  /** Rings the bell for every book lent, through a request that throws for one of them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val ringSnapping = automation("RingLoans")
    .triggeredBy(borrowed)
    .calls(Bell): (event, _) =>
      if event.data.book == cursed then throw IllegalStateException("The bell's rope snapped")
      else Some(event.data.book)

  val snapping = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringSnapping)

  /** Notices a member of a book, through a decision that throws for one of them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val noticeSnapping = command[Notice]("Notice")
    .emits(noticed)
    .decide: (input, _, _, _) =>
      if input.book == cursed then throw IllegalStateException("The notice's pen snapped")
      else Right(Accept(List(noticed(Noticed(id, input.member, input.book))), ()))

  val noticeBorrowers = automation("NoticeLoans")
    .triggeredBy(borrowed)
    .issues(noticeSnapping)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .metadata(_ => automaton)

  val deciding = EventModel("Noticing")(events, EmptyTuple, noticeSnapping, EmptyTuple, noticeBorrowers)

  /** How often each member was noticed, which nobody can say of one noticed of the cursed book. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Reminders = readModel(
    projection("Reminders", by = Member)(0).on(noticed): (count, event) =>
      if event.data.book == cursed then throw IllegalStateException("The reminders' shelf broke") else count + 1,
    int,
    version = 1,
    Inline
  )

  val remindEveryLoan = automation("NoticeLoans")
    .triggeredBy(borrowed)
    .issues(Noticing.noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .metadata(_ => automaton)

  val folding = EventModel("Noticing")(events, EmptyTuple, Noticing.noticing, Reminders, remindEveryLoan)

  /** The bell without its automation, as a deploy that removed it declares it. */
  val silent = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple)

  /** Settings that run the bell with a window of `concurrency` events, and pause from a second up to four. */
  def pausing(concurrency: Int = 1, enabled: Boolean = true): Store.Settings =
    Store.Settings(automations =
      Map(
        "RingLoans" -> Store.Settings
          .Automation(concurrency, enabled, pauses = Store.Settings.Doubling(initial = 1.second, limit = 4.seconds))
      )
    )

  /** A bell that rings for every book but those that `broken` holds by then, and records each call in `rung`. */
  final class Ringer(val rung: Ref[List[BookId]], val broken: Ref[Set[BookId]]):
    val ring: BookId => Task[Unit] = book =>
      rung.update(_ :+ book) *> ZIO.whenZIO(broken.get.map(_.contains(book)))(ZIO.fail(Broken())).unit

    /** The books it was asked to ring for since this was asked last. */
    val lately: Task[List[BookId]] = rung.getAndSet(Nil)

  def ringer(broken: BookId*): Task[Ringer] =
    (Ref.make(List.empty[BookId]), Ref.make(broken.toSet)).mapN(Ringer(_, _))

  def books(names: String*): List[BookId] = names.toList.map(BookId(_))

  /** What the automation of `status` set aside, those that failed most first. The models of this suite have one. */
  def setAside(status: Status): List[Status.Failed[Position]] = status.runners.flatMap:
    case Status.Runner.Automation(_, _, _, attempts) => attempts.setAside.most
    case _                                           => Nil

  def advance(duration: FiniteDuration): Task[Unit] = TestClock.adjust(zio.Duration.fromScala(duration))

  def apply(database: Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Setting aside")(
      suite("While one event keeps failing, every later one is handled")(
        on("as a port doesn't answer"): factory =>
          Store[Task](ringing, factory).use: store =>
            for
              bell <- ringer(cursed)
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              positions <- loans(factory)
              settled <- store.settle((Bell = bell.ring))
              rung <- bell.lately
            yield assertTrue(
              rung == books("1", "2", "3"),
              settled == Settled(List(Settled.Failed(Tried.Event("RingLoans", positions.head), failures = 1)(Broken())))
            ),
        on("as a port dies, which its handler never meant to raise"): factory =>
          Store[Task](ringing, factory).use: store =>
            for
              rung <- Ref.make(List.empty[BookId])
              ring = (book: BookId) => rung.update(_ :+ book) *> ZIO.die(Broken()).when(book == cursed).unit
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              settled <- store.settle((Bell = ring))
              rung <- rung.get
            yield assertTrue(rung == books("1", "2", "3"), classes(settled) == List("Unanswered")),
        on("as its command is rejected for a reason the automation doesn't drop"): factory =>
          Store[Task](model, factory).use: store =>
            for
              // Bob never joined, so every notice of his loans is refused, and he has two of them
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(bob, "1"), lend(bob, "2"))
              _ <- store.seed(automaton)(lend(alice, "3"), lend(alice, "4"))
              settled <- store.settle
              notices <- noticesIn(factory)
            yield assertTrue(notices == 2, classes(settled) == List("Undropped", "Undropped")),
        on("as the automation throws"): factory =>
          Store[Task](snapping, factory).use: store =>
            for
              bell <- ringer()
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              settled <- store.settle((Bell = bell.ring))
              rung <- bell.lately
            yield assertTrue(rung == books("2", "3"), classes(settled) == List("Unreactable")),
        on("as its command throws"): factory =>
          Store[Task](deciding, factory).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              settled <- store.settle
              notices <- noticesIn(factory)
            yield assertTrue(notices == 2, classes(settled) == List("Unreactable")),
        on("as an inline read model throws that its command's event is folded into"): factory =>
          Store[Task](folding, factory).use: store =>
            for
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              settled <- store.settle
              reminders <- store.get(Reminders, alice)
            yield assertTrue(reminders == 2, classes(settled) == List("Unfoldable"))
      ),
      on("an event that fails is tried again after pauses that grow up to their limit, and is done once it succeeds"):
        factory =>
          Store[Task](ringing, factory, pausing()).use: store =>
            for
              bell <- ringer(cursed)
              _ <- store.seed(automaton)(lend(alice, "1"))
              _ <- store.settle((Bell = bell.ring))
              first <- bell.lately
              // Settles at each of the twelve seconds that follow, and says at which of them the bell was asked to ring
              seconds <- List
                .range(1, 13)
                .traverse: second =>
                  advance(1.second) *> store.settle((Bell = bell.ring)) *> bell.lately.map(_.as(second))
                .map(_.flatten)
              failing <- store.status.map(setAside(_).map(_.failure.times))
              _ <- bell.broken.set(Set.empty)
              _ <- advance(4.seconds)
              settled <- store.settle((Bell = bell.ring))
              succeeded <- bell.lately
              open <- store.status.map(setAside)
              _ <- advance(1.hour) *> store.settle((Bell = bell.ring))
              after <- bell.lately
            yield assertTrue(
              first == List(cursed),
              // A second after the first failure, two after the second, and four after each later one
              seconds == List(1, 3, 7, 11),
              failing == List(5),
              settled == Settled(Nil),
              succeeded == List(cursed),
              open.isEmpty,
              after.isEmpty
            )
      ,
      on("an attempt goes by what is so by then, so an event that became pointless is skipped and no longer open"):
        factory =>
          Store[Task](unnoticed, factory).use: store =>
            for
              bell <- ringer(cursed)
              _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"))
              _ <- store.settle((Bell = bell.ring))
              failing <- store.status.map(setAside(_).size)
              // Somebody else notices her of it meanwhile
              _ <- store.seed(automaton)(noticed(Noticed(id, alice, cursed)))
              _ <- bell.lately *> advance(1.second)
              settled <- store.settle((Bell = bell.ring))
              rung <- bell.lately
              open <- store.status.map(setAside)
            yield assertTrue(failing == 1, settled == Settled(Nil), rung.isEmpty, open.isEmpty)
      ,
      on("an attempt mints the same values for the command as the one before, derived from the event's id"): factory =>
        val trigger = UUID(7, 7)
        def issued(factory: Backend.Factory[Task], broken: BookId*): Task[Option[UUID]] =
          Store[Task](unnoticed, factory).use: store =>
            for
              bell <- ringer(broken*)
              _ <- store.seed(automaton)(joined(Joined(alice)))
              _ <- store.seed(List(stored(lend(alice, "1"), trigger)))
              _ <- ZIO.foreachDiscard(broken)(_ => store.step(ringUnnoticed, (Bell = bell.ring)))
              _ <- bell.broken.set(Set.empty) *> advance(1.hour)
              reaction <- store.step(ringUnnoticed, (Bell = bell.ring))
            yield reaction match
              case Reaction.Issued(_, List(event)) => Some(noticeOf(event).id)
              case _                               => None
        for
          once <- issued(factory)
          again <- database.flatMap(issued(_, cursed))
        yield assertTrue(once.isDefined, once == again)
      ,
      suite("The concurrency window")(List(1, 3).map: concurrency =>
        on(s"never handles more than $concurrency at once, retries included"): factory =>
          Store[Task](ringing, factory, pausing(concurrency)).use: store =>
            for
              running <- Ref.make(0)
              most <- Ref.make(0)
              // Whoever is called waits until the window is full, which it only ever is if that many run at once
              full <- Promise.make[Nothing, Unit].flatMap(Ref.make)
              failing <- Ref.make(true)
              started = running
                .updateAndGet(_ + 1)
                .flatMap: now =>
                  most.update(_.max(now)) *> full.get.flatMap(_.succeed(())).when(now >= concurrency)
              ring = (_: BookId) =>
                ZIO.acquireReleaseWith(started)(_ => running.update(_ - 1)): _ =>
                  full.get.flatMap(_.await) *> ZIO.yieldNow.repeatN(50) *>
                    ZIO.whenZIO(failing.get)(ZIO.fail(Broken())).unit
              _ <- store.seed(automaton)(List.range(0, 6).map(book => lend(alice, s"$book"))*)
              _ <- store.settle((Bell = ring))
              _ <- failing.set(false) *> Promise.make[Nothing, Unit].flatMap(full.set) *> advance(1.second)
              _ <- store.seed(automaton)(List.range(6, 12).map(book => lend(alice, s"$book"))*)
              settled <- store.settle((Bell = ring))
              most <- most.get
            yield assertTrue(settled == Settled(Nil), most == concurrency)),
      on("with many events set aside, a new one is handled after at most one retry"): factory =>
        Store[Task](ringing, factory, pausing()).use: store =>
          val old = List.range(0, 20).map(book => s"old $book")
          for
            bell <- ringer(books(old*)*)
            _ <- store.seed(automaton)(old.map(lend(alice, _))*)
            _ <- store.settle((Bell = bell.ring))
            _ <- bell.lately *> advance(1.second)
            _ <- store.seed(automaton)(lend(alice, "new 0"), lend(alice, "new 1"), lend(alice, "new 2"))
            _ <- store.settle((Bell = bell.ring))
            rung <- bell.lately
          yield assertTrue(
            rung.size == 23,
            List.range(0, 3).forall(book => rung.indexOf(BookId(s"new $book")) <= 2 * book + 1)
          )
      ,
      on("an event that was cut off while it was handled is handled again, and those handled before it are not"):
        factory =>
          Store[Task](ringing, factory).use: store =>
            for
              reached <- Promise.make[Nothing, Unit]
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
              stuck = (book: BookId) => (reached.succeed(()) *> ZIO.never).when(book == BookId("2")).unit
              handling <- store.settle((Bell = stuck)).fork
              _ <- reached.await *> handling.interrupt
              bell <- ringer()
              (failures, settled, rung) <- Store[Task](ringing, factory).use: next =>
                for
                  failures <- next.status.map(setAside)
                  settled <- next.settle((Bell = bell.ring))
                  rung <- bell.lately
                yield (failures, settled, rung)
            // The second one comes first, as it is due since it was taken
            yield assertTrue(failures.isEmpty, settled == Settled(Nil), rung == books("2", "3"))
      ,
      suite("A store that fails sets nothing aside, and no event is left out once it is back, if it fails")(
        Outages.all.map: (name, failing) =>
          on(name): factory =>
            for
              down <- Ref.make(false)
              bell <- ringer()
              outcome <- Store[Task](unnoticed, factory.map(failing(_, down.get)), pausing()).use: store =>
                for
                  _ <- store.seed(automaton)(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
                  _ <- down.set(true)
                  failed <- store.settle((Bell = bell.ring)).exit
                  _ <- down.set(false)
                  open <- store.status.map(setAside)
                  settled <- store.settle((Bell = bell.ring))
                  notices <- noticesIn(factory)
                yield (failed.isFailure, open, settled, notices)
              rung <- bell.lately
            yield assertTrue(outcome == (true, Nil, Settled(Nil), 2), rung.toSet == books("1", "2").toSet)
      ),
      on("how often an event failed and when it is tried next outlive the store"): factory =>
        for
          bell <- ringer(cursed)
          before <- Store[Task](ringing, factory, pausing()).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"))
              _ <- store.settle((Bell = bell.ring))
              _ <- advance(1.second)
              _ <- store.settle((Bell = bell.ring))
              status <- store.status
            yield setAside(status)
          _ <- bell.lately
          outcome <- Store[Task](ringing, factory, pausing()).use: store =>
            for
              after <- store.status.map(setAside)
              _ <- advance(1.second)
              _ <- store.settle((Bell = bell.ring))
              early <- bell.lately
              _ <- advance(1.second)
              _ <- store.settle((Bell = bell.ring))
              due <- bell.lately
              failures <- store.status.map(setAside(_).map(_.failure.times))
            yield (after, early, due, failures)
        yield assertTrue(before.map(_.failure.times) == List(2), outcome == (before, Nil, List(cursed), List(3))),
      on("the status shows what is set aside, how often it failed, the class of the last error, and the next attempt"):
        factory =>
          Store[Task](ringing, factory, pausing()).use: store =>
            for
              bell <- ringer(books("1", "3")*)
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
              _ <- store.settle((Bell = bell.ring))
              _ <- advance(1.second)
              _ <- store.seed(automaton)(lend(alice, "3"))
              _ <- store.settle((Bell = bell.ring))
              status <- store.status
              loans <- loans(factory)
              broken = classOf[Broken].getName
            yield assertTrue(
              setAside(status) == List(
                // The first loan failed at the start and a second in, and the third one once, a second in
                Status.Failed(loans(0), Status.Failure(times = 2, broken), due = Instant.EPOCH.plusSeconds(3)),
                Status.Failed(loans(2), Status.Failure(times = 1, broken), due = Instant.EPOCH.plusSeconds(2))
              ),
              state(status) == Some(Status.State.Running),
              progress(status).values.forall(_.checkpoint == status.head)
            )
      ,
      on("a signal reports each failure, and the event that succeeded after one"): factory =>
        for
          (record, recorded) <- Conformance.recording
          bell <- ringer(cursed)
          _ <- Store[Task](ringing, factory, pausing(), record).use: store =>
            for
              _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"))
              _ <- store.settle((Bell = bell.ring))
              _ <- advance(1.second) *> store.settle((Bell = bell.ring))
              _ <- bell.broken.set(Set.empty)
              _ <- advance(2.seconds) *> store.settle((Bell = bell.ring))
            yield ()
          signals <- recorded.map(_.collect { case signal: Signal.Automation => signal })
          loan <- loans(factory).map(_.head)
          broken = classOf[Broken].getName
        yield assertTrue(
          signals == List(
            Signal.Automation.SetAside("RingLoans", loan, failures = 1, broken, retryIn = 1.second),
            Signal.Automation.SetAside("RingLoans", loan, failures = 2, broken, retryIn = 2.seconds),
            Signal.Automation.Recovered("RingLoans", loan, failures = 2)
          )
        ),
      on("settling ends, however short the pauses are, and tries nothing twice"): factory =>
        val settings = Store.Settings(automations =
          Map("RingLoans" -> Store.Settings.Automation(pauses = Store.Settings.Doubling(Duration.Zero, Duration.Zero)))
        )
        Store[Task](ringing, factory, settings).use: store =>
          for
            bell <- ringer(books("1", "2")*)
            _ <- store.seed(automaton)(lend(alice, "1"), lend(alice, "2"), lend(alice, "3"))
            settled <- store.settle((Bell = bell.ring))
            rung <- bell.lately
          yield assertTrue(rung.sortBy(_.value) == books("1", "2", "3"), settled.failed.map(_.failures) == List(1, 1))
      ,
      on("settling answers with what failed each, and with what"): factory =>
        Store[Task](ringing, factory).use: store =>
          for
            bell <- ringer(cursed)
            _ <- store.seed(automaton)(lend(alice, "1"))
            settled <- store.settle((Bell = bell.ring))
          yield assertTrue(settled.failed.map(_.cause) match
            case List(unanswered @ Unanswered(Tried.Event("RingLoans", _), "Bell")) =>
              unanswered.cause match
                case _: Broken => true
                case _         => false
            case _ => false),
      on("what an automation set aside goes with its registration once it isn't declared anymore"): factory =>
        for
          bell <- ringer(cursed)
          _ <- Store[Task](ringing, factory).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store.settle((Bell = bell.ring))
          _ <- bell.lately
          _ <- Store[Task](silent, factory).use_
          (open, rung) <- Store[Task](ringing, factory).use: store =>
            for
              open <- store.status.map(setAside)
              _ <- advance(1.hour) *> store.settle((Bell = bell.ring))
              rung <- bell.lately
            yield (open, rung)
        yield assertTrue(open.isEmpty, rung.isEmpty),
      suite("An event that a version still handles as another one takes the store over by force failed once")(
        List("answers" -> ZIO.unit, "raises an error" -> ZIO.fail(Broken())).map: (name, answer) =>
          on(s"if its port $name afterwards"): factory =>
            Store[Task](ringing, factory).use: store =>
              for
                reached <- Promise.make[Nothing, Unit]
                replaced <- Promise.make[Nothing, Unit]
                _ <- store.seed(automaton)(lend(alice, "1"))
                slow = (_: BookId) => reached.succeed(()) *> replaced.await *> answer
                handling <- store.settle((Bell = slow)).exit.fork
                _ <- reached.await
                bell <- ringer()
                impatient = Store.Settings(handover = Duration.Zero)
                (refused, open, settled, rung) <- Store[Task](Ports.noticing, factory, impatient).use: next =>
                  for
                    _ <- replaced.succeed(())
                    refused <- handling.join
                    open <- next.status.map(setAside)
                    settled <- next.settle((Bell = bell.ring))
                    _ <- advance(1.second) *> next.settle((Bell = bell.ring))
                    rung <- bell.lately
                  yield (refused, open, settled, rung)
              yield assertTrue(
                refused.causeOption
                  .flatMap(_.failureOption)
                  .exists:
                    case _: Defect.Replaced => true
                    case _                  => false
                ,
                // It wrote nothing anymore, neither that the event ended nor how
                open.isEmpty,
                settled.failed.map(_.failures) == List(1),
                classes(settled) == List("Crashed"),
                rung == List(cursed)
              )
      ),
      on("what an automation set aside stays while it is switched off"): factory =>
        for
          bell <- ringer(cursed)
          _ <- Store[Task](ringing, factory, pausing()).use: store =>
            store.seed(automaton)(lend(alice, "1")) *> store.settle((Bell = bell.ring))
          _ <- bell.lately *> bell.broken.set(Set.empty) *> advance(1.hour)
          (status, off) <- Store[Task](ringing, factory, pausing(enabled = false)).use: store =>
            store.settle((Bell = bell.ring)) *> (store.status, bell.lately).tupled
          on <- Store[Task](ringing, factory, pausing()).use(_.settle((Bell = bell.ring)) *> bell.lately)
        yield assertTrue(
          state(status) == Some(Status.State.Disabled),
          setAside(status).map(_.failure.times) == List(1),
          off.isEmpty,
          on == List(cursed)
        )
    )

  /** The simple names of the classes of what failed, without what they wrap. */
  def classes(settled: Settled): List[String] = settled.failed.map(_.cause.getClass.getSimpleName)

  /** The ways in which a store can fail while an automation handles an event. */
  object Outages:
    type Outage = (Backend[Task], Task[Boolean]) => Backend[Task]

    val lost: Throwable = IllegalStateException("The connection is lost")

    def unless[A](down: Task[Boolean], error: Throwable = lost)(task: Task[A]): Task[A] =
      ZIO.whenZIO(down)(ZIO.fail(error)) *> task

    /** `factory`, whose stores can't write anything while they are `down`. */
    def lasting(factory: Backend.Factory[Task], down: Task[Boolean]): Backend.Factory[Task] =
      factory.map: backend =>
        new Forwarding(backend):
          override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
            unless(down)(backend.transaction(body))

    val all: List[(String, Outage)] = List(
      "as the head is read" -> ((backend, down) =>
        new Forwarding(backend):
          override val head = unless(down)(backend.head)
      ),
      "as an event is taken" -> ((backend, down) =>
        new Forwarding(backend):
          override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
            unless(down)(backend.transaction(body))
      ),
      "after the checkpoint moved, as the event's start is written" -> ((backend, down) =>
        new Forwarding(backend):
          override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
            backend.transaction: transaction =>
              body:
                new Forwarding.Transaction(transaction):
                  override def writeEntry(runner: RunnerId, entry: Backend.Entry) =
                    unless(down)(transaction.writeEntry(runner, entry))
      ),
      "as the decision model is read" -> ((backend, down) =>
        new Forwarding(backend):
          override def read(query: Query, after: Position, upTo: Position) =
            fs2.Stream.exec(unless(down)(ZIO.unit)) ++ backend.read(query, after, upTo)
      ),
      "as the command appends" -> ((backend, down) =>
        new Forwarding(backend):
          override def appending[A](body: Backend.Appending[Task] => Task[A]) = unless(down)(backend.appending(body))
      ),
      "as the store-wide lock isn't free" -> ((backend, down) =>
        new Forwarding(backend):
          override def appending[A](body: Backend.Appending[Task] => Task[A]) =
            unless(down, Defect.LockTimeout(5.seconds))(backend.appending(body))
      ),
      "as the event's end is written" -> ((backend, down) =>
        new Forwarding(backend):
          override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
            backend.transaction: transaction =>
              body:
                new Forwarding.Transaction(transaction):
                  override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken) =
                    unless(down)(transaction.deleteEntry(runner, taken))
      )
    )
