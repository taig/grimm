package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Held
import io.taig.grimm.Lockers
import io.taig.grimm.Noticing
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.command
import io.taig.grimm.rejection
import io.taig.grimm.scenario.LibraryScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.otter.component.JsonComponent.*
import zio.Clock
import zio.Fiber
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** The part of the conformance suite about commands that race: whoever changes what a command decides on meanwhile, the
  * command is accepted or rejected, because its last attempt holds the store-wide lock (ADR 0049).
  */
object Races:
  /** How often a command decides again: never, so its first attempt is its last, once, and as often as by default. */
  val retries: List[Int] = List(0, 1, Store.Settings.default.retries)

  /** How often a command conflicted and decided again, by the `signals` its store reported. */
  def retried(signals: List[Signal]): Int = signals.count:
    case _: Signal.Command.Retried => true
    case _                         => false

  /** `backend`, running what `meanwhile` holds, once, inside an appending transaction that has just read events. */
  final class AfterRead(backend: Backend[Task], meanwhile: Task[Unit]) extends Forwarding(backend):
    override def appending[A](body: Backend.Appending[Task] => Task[A]) = super.appending: transaction =>
      body:
        new Forwarding.Appending(transaction):
          override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]) =
            super.events(query, after, upTo, limit) <* meanwhile

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    /** The suite about `callers` at once on a store of `model`: the test that they `end` as `check` says, for each of
      * `retries`.
      */
    def meeting[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](model: X)(callers: String, end: String)(
        check: Store[Task, X] => Task[TestResult]
    ): Spec[Any, Throwable] =
      suite(callers)(
        retries.map(number =>
          test(s"$end, with $number retries"):
            Conformance.store(database, model, Store.Settings(retries = number)).use(check)
        )*
      )

    /** What `callers`, numbered from 0, get from `execute` at once. */
    def atOnce[A](callers: Int)(execute: Int => Task[A]): Task[List[A]] =
      ZIO.foreachPar(List.range(0, callers))(execute)

    /** What `first` gives on a store of `model` after `history`, without retries, and what `second` gives, which comes
      * once `first` has read, and has time to append before `first` does. Nothing for `second` if `first` read nothing
      * in the transaction that holds the lock.
      */
    def whileReading[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton, A, B](
        model: X
    )(history: Store[Task, X] => Task[Unit])(
        first: Store[Task, X] => Task[A],
        second: Store[Task, X] => Task[B]
    ): Task[(A, Option[B])] =
      for
        interleave <- Ref.make[Task[Unit]](ZIO.unit)
        racing <- Ref.make(Option.empty[Fiber[Throwable, B]])
        factory <- database
        reading = factory.map(AfterRead(_, interleave.getAndSet(ZIO.unit).flatten))
        results <- Conformance
          .store[X](ZIO.succeed(reading), model, Store.Settings(retries = 0))
          .use: store =>
            for
              _ <- history(store)
              _ <- interleave.set:
                second(store).forkDaemon.flatMap(fiber => racing.set(Some(fiber))) *>
                  ZIO.withClock(Clock.ClockLive)(ZIO.sleep(zio.Duration.fromMillis(250)))
              first <- first(store)
              second <- racing.get.flatMap(ZIO.foreach(_)(_.join))
            yield (first, second)
      yield results

    /** What borrowing the last of `capacity` places ends in with two retries, if someone else borrows from that shelf
      * right before each of its three attempts can append, and how often it decided again.
      */
    def outrun(capacity: Int) =
      for
        rivals <- Ref.make(List.empty[Task[Unit]])
        (record, recorded) <- Conformance.recording
        factory <- database
        // What a rival appends has no rival of its own
        next = rivals
          .getAndSet(Nil)
          .flatMap:
            case rival :: others => rival *> rivals.set(others)
            case Nil             => ZIO.unit
        raced = factory.map(BeforeAppend(_, next))
        result <- Conformance
          .store(ZIO.succeed(raced), library, Store.Settings(retries = 2), record)
          .use: store =>
            val borrowing =
              (number: Int) => store.seed(librarian)(borrowed(Borrowed(bob, BookId(s"$number"), Location(front))))
            store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity))) *>
              rivals.set(List(1, 2, 3).map(borrowing)) *>
              store.execute(borrow)(Borrow(alice, BookId("4"), front), librarian)
        signals <- recorded
      yield (result, retried(signals))

    suite("Races")(
      suite("A command that loses every race before its last attempt")(
        test("is accepted if there is still room"):
          outrun(capacity = 4).map((result, retried) => assertTrue(result.isRight, retried == 2))
        ,
        test("is refused for what the last of the others changed"):
          outrun(capacity = 3).map((result, retried) => assertTrue(result == Left(ShelfFull), retried == 2))
      ),
      test("A command that throws while it holds the store-wide lock gives it back"):
        Conformance
          .store(database, Noticing.broken, Store.Settings(retries = 0))
          .use: store =>
            val notice = Noticing.Notice(alice, BookId("1"))
            for
              _ <- store.seed(librarian)(joined(Joined(alice)))
              thrown <- store.execute(Noticing.snap)(notice, librarian).exit
              accepted <- store.execute(Noticing.noticing)(notice, librarian)
            yield assertTrue(thrown.isFailure, accepted.isRight)
      ,
      meeting(library)(
        "Callers at once who take a place on one shelf",
        "are all accepted, or refused once the shelf is full"
      ): store =>
        for
          _ <- store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 10)))
          results <- atOnce(30): number =>
            store.execute(borrow)(Borrow(MemberId(s"member $number"), BookId(s"$number"), front), librarian)
        yield assertTrue(
          results.count(_.isRight) == 10,
          results.flatMap(_.left.toOption).distinct == List(ShelfFull)
        ),
      meeting(Lockers.model)(
        "Callers at once who claim one value, which only the constraint's guard reads",
        "are refused by the constraint, all but the one that holds it"
      ): store =>
        val locker = Lockers.LockerId("1")
        val taking = (number: Int) =>
          val member = MemberId(s"member $number")
          store.execute(Lockers.take)(Lockers.Take(locker, member), librarian).map(member -> _)
        atOnce(20)(taking).map: results =>
          val holders = results.collect { case (member, Right(_)) => member }
          assertTrue(
            holders.size == 1,
            results.flatMap(_._2.left.toOption).distinct ==
              holders.map(holder => Lockers.Occupancy.rejection(Held(locker, holder)))
          )
      ,
      meeting(Corrections.model)(
        "Callers at once who correct one personal value",
        "are refused as outdated, all but the one that found it as it was"
      ): store =>
        for
          _ <- store.seed(Members.author)(Members.introduce(Members.ada, "Ada"))
          results <- atOnce(20): number =>
            store.execute(Corrections.correct)(Corrections.of(Members.ada, "Ada", s"Ada $number"), librarian)
          name <- store.get(Members.Names, Members.ada)
        yield assertTrue(
          results.flatMap(_.toOption).map(accepted => Some(accepted.reply)) == List(name),
          results.flatMap(_.left.toOption).distinct == List(Corrections.Outdated)
        ),
      suite("A command that comes while the last attempt of another one reads waits for it, and is decided after it")(
        test("on what the decision model reads"):
          whileReading(library)(_.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 1))))(
            _.execute(borrow)(Borrow(alice, BookId("1"), front), librarian),
            _.execute(borrow)(Borrow(bob, BookId("2"), front), librarian)
          ).map((first, second) => assertTrue(first.isRight, second == Some(Left(ShelfFull))))
        ,
        test("on what only the guard of a constraint reads"):
          val locker = Lockers.LockerId("1")
          whileReading(Lockers.model)(_ => ZIO.unit)(
            _.execute(Lockers.take)(Lockers.Take(locker, alice), librarian),
            _.execute(Lockers.take)(Lockers.Take(locker, bob), librarian)
          ).map: (first, second) =>
            assertTrue(first.isRight, second == Some(Left(Lockers.Occupancy.rejection(Held(locker, alice)))))
        ,
        test("on a personal value"):
          whileReading(Corrections.model)(_.seed(Members.author)(Members.introduce(Members.ada, "Ada")))(
            _.execute(Corrections.correct)(Corrections.of(Members.ada, "Ada", "Ada King"), librarian),
            _.execute(Corrections.correct)(Corrections.of(Members.ada, "Ada", "Ada Byron"), librarian)
          ).map((first, second) => assertTrue(first.isRight, second == Some(Left(Corrections.Outdated))))
      )
    )

/** Members whose names are corrected: a decision on a personal value, which it changes. */
object Corrections:
  import Members.*

  /** A correction of `member`'s name from what the caller believes it is to what it should be. */
  final case class Correct(member: MemberId, from: Personal[MemberId, String], to: Personal[MemberId, String])

  def of(member: MemberId, from: String, to: String): Correct =
    Correct(member, Revealed(member, from), Revealed(member, to))

  /** The name isn't what the caller believes it is. */
  val Outdated = rejection("Outdated")

  /** Replies with the name as it is corrected, if it is what the caller believes. */
  val correct = command(
    "Correct",
    input = (field("member", memberId) :*
      field("from", io.taig.grimm.personal(Member, string)) :*
      field("to", io.taig.grimm.personal(Member, string))).to[Correct],
    reply = io.taig.grimm.personal(Member, string)
  )
    .reads(input => (named = Named.of(input.member)))
    .emits(renamed)
    .rejects(Outdated)
    .decide: (input, state, _, _) =>
      if state.named.contains(input.from) then Right(Accept(List(renamed(Rename(input.member, input.to))), input.to))
      else Left(Outdated)

  val model = EventModel("Corrections")(events, constraints = EmptyTuple, commands = correct, readModels = Names)
