package io.taig.grimm.scenario

import cats.effect.std.CountDownLatch
import fs2.Stream
import io.taig.grimm.Announcing
import io.taig.grimm.Announcing.*
import io.taig.grimm.ClubId
import io.taig.grimm.Clubs
import io.taig.grimm.Clubs.*
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.Borrowed
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.Location
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfBuilt
import io.taig.grimm.Fixture.ShelfFull
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Fixture.shelfBuilt
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction
import io.taig.grimm.Unreactable
import io.taig.grimm.scenario.AnnouncingScenarios.*
import io.taig.grimm.scenario.ClubScenarios.*
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Conformance.store
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import zio.FiberRef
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

/** The part of the conformance suite about decisions and automations that read in steps: the fixture's scenarios on a
  * store, and races with another writer, who changes what one of the steps read, and so perhaps what the next one reads
  * by.
  */
object Steps:
  /** `backend`, running `between` right before the read of the backend that is the `number`th since `reads` was last
    * reset: another writer's append that lands after one step was read, and before the next one is.
    */
  final class BeforeRead(backend: Backend[Task], number: Int, reads: Ref[Int], between: Task[Unit])
      extends Forwarding(backend):
    override def read(query: Query, after: Position, upTo: Position) =
      Stream.eval(reads.updateAndGet(_ + 1).flatMap(read => between.when(read == number))) >>
        backend.read(query, after, upTo)

  /** What `run` gives on a store of `model` that reports to `signals`, after `history`, if another writer runs `racing`
    * once in the meantime: right before the `amid`th read that `run` makes of the backend, or without one, at the
    * latest point, right before it takes the store-wide lock.
    */
  def interleaved[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton, A](
      database: Database,
      model: X,
      amid: Option[Int] = None,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => Task[Unit] = Signal.ignore[Task]
  )(history: Store[Task, X] => Task[Unit], racing: Store[Task, X] => Task[Unit])(
      run: Store[Task, X] => Task[A]
  ): Task[A] =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      reads <- Ref.make(0)
      factory <- database
      between = interleave.getAndSet(ZIO.unit).flatten
      raced = factory.map: backend =>
        amid.fold(BeforeAppend(backend, between))(BeforeRead(backend, _, reads, between))
      result <- store[X](ZIO.succeed(raced), model, settings, signals).use: store =>
        history(store) *> interleave.set(racing(store)) *> reads.set(0) *> run(store)
    yield result

  def apply(database: Database): Spec[Any, Throwable] =
    suite("Reading in steps")(decisions(database), reactions(database))

  def decisions(database: Database): Spec[Any, Throwable] =
    type Clubbing = Store[Task, Clubs.model.type]

    val runner = StoreRunner(Clubs.model, store(database, Clubs.model))

    /** What `execute` gives after `history`, if another writer appends `racing` in the meantime, and how often it
      * conflicted and decided again.
      */
    def race[A](amid: Option[Int] = None, settings: Store.Settings = Store.Settings.default)(
        history: Happened*
    )(racing: Happened*)(execute: Clubbing => Task[A]): Task[(A, Int)] =
      for
        (record, recorded) <- Conformance.recording
        result <- interleaved(database, Clubs.model, amid, settings, record)(
          _.seed(librarian)(history*),
          _.seed(librarian)(racing*)
        )(execute)
        signals <- recorded
      yield (result, Races.retried(signals))

    /** Whether what `execute` gives is `expected` after `history`, if another writer appends `racing` in the meantime:
      * once it conflicted and decided again, and at once if its only attempt is its last, which reads under the lock.
      */
    def lost[A](history: Happened*)(racing: Happened*)(execute: Clubbing => Task[A])(expected: A): Task[TestResult] =
      for
        again <- race()(history*)(racing*)(execute)
        locked <- race(settings = Store.Settings(retries = 0))(history*)(racing*)(execute)
      yield assertTrue(again == (expected, 1), locked == (expected, 0))

    val quitting = (store: Clubbing) => store.execute(quit)(Quit(alice), librarian)
    val lending = (store: Clubbing) => store.execute(lend)(Lend(book, alice), librarian)
    val handing = (store: Clubbing) => store.execute(handOver)(HandOver(book, bob), librarian)

    /** Bob is in the poetry club, which reserved a shelf with room for one, too: the chess club's book can go there. */
    val neighboured = founded ++ List(
      shelfBuilt(ShelfBuilt(back, capacity = 1)),
      joining(bob, poetry),
      shelfReserved(ShelfReserved(back, poetry))
    )

    /** The only member of a club leaves the library, which dissolves it, while another one joins it. They always meet:
      * neither appends before both have read, as each runs `beforeAppend`, so the one that appends second conflicts and
      * decides again. Gives the club, a new one for each `number`, and what each of the two was refused for, if it was.
      */
    def dissolving(store: Clubbing, beforeAppend: FiberRef[Task[Unit]], number: Int) =
      val club = ClubId(s"club $number")
      val founder = MemberId(s"founder $number")
      val joiner = MemberId(s"joiner $number")
      val departing = store.execute(quit)(Quit(founder), librarian)
      val entering = store.execute(join)(ClubJoined(membership(joiner, club), club, joiner), librarian)
      for
        _ <- store.seed(librarian)(joining(founder, club))
        met <- CountDownLatch[Task](2)
        // One that is done without an append releases the other, too, which would wait for it forever otherwise
        (departed, entered) <- beforeAppend.locally(met.release *> met.await):
          departing.ensuring(met.release.orDie) <&> entering.ensuring(met.release.orDie)
      yield (club, departed.left.toOption, entered.left.toOption)

    suite("Decisions")(
      suite("The fixture's decisions on a store")(
        ClubScenarios.commands.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      test("a deletion conflicts with a change of what its second step read, and is decided again on it"):
        lost(founded*)(joining(bob, chess))(quitting)(Left(OthersRemain(chess)))
      ,
      test("a deletion conflicts with a change of what its first step found, and then reads by what it finds now"):
        lost((founded :+ joining(bob, poetry))*)(joining(alice, poetry))(quitting)(Left(OthersRemain(poetry)))
      ,
      test("a deletion conflicts with a change of what its third step read, by what its second one found"):
        lost(founded*)(borrowing(bob, other))(quitting)(Left(BooksOut))
      ,
      test("a named model's steps are guarded as well: what is reached through something optional"):
        lost(founded*)(shelfGivenUp(ShelfGivenUp(front, chess)))(lending)(Left(NotShared))
      ,
      test("a named model's steps are guarded as well: the holder of a constraint's value"):
        // Names only the club, and no projection handles it: the holder's own read alone selects it
        lost(founded*)(clubDissolved(ClubDissolved(chess)))(lending)(Left(NotShared))
      ,
      test("a named model's steps are guarded as well: what is reached through each of several"):
        // Borrowed from another shelf, so that only the read of bob's loans selects it
        lost((founded :+ joining(bob, chess))*)(borrowed(Borrowed(bob, other, Location(back))))(lending)(
          Left(LimitReached(1))
        )
      ,
      test("a nested model's steps are guarded as well: one bound to something optional"):
        lost(neighboured*)(borrowing(bob, other))(handing)(Left(BooksOut))
      ,
      test("a nested model's steps are guarded as well: one bound to several"):
        lost(neighboured*)(borrowed(Borrowed(alice, other, Location(back))))(handing)(Left(ShelfFull))
      ,
      test("a change of what was read by a key that was lost again doesn't conflict"):
        val history = founded ++ List(joining(alice, poetry), joining(bob, poetry), leaving(alice, poetry))
        race()(history*)(leaving(bob, poetry))(quitting).map: (result, retried) =>
          assertTrue(result.map(_.events.map(_.eventType)) == Right(List("ClubDissolved", "LibraryLeft")), retried == 0)
      ,
      test("every step reads the same state: what is appended between two of them conflicts, and is in neither"):
        // The second step would refuse at once if it read bob, and nothing would be decided again
        race(amid = Some(2))(founded*)(joining(bob, chess))(quitting).map: (result, retried) =>
          assertTrue(result == Left(OthersRemain(chess)), retried == 1)
      ,
      test("nobody is left in a dissolved club when deletions and joins run at once, whichever is first"):
        ZIO.scoped:
          for
            (record, recorded) <- Conformance.recording
            beforeAppend <- FiberRef.make[Task[Unit]](ZIO.unit)
            factory <- database
            meeting = factory.map(BeforeAppend(_, beforeAppend.get.flatten))
            races <- Store[Task](Clubs.model, meeting, signals = record).use: store =>
              ZIO.foreachPar(List.range(0, 100))(dissolving(store, beforeAppend, _)).withParallelism(4)
            signals <- recorded
          yield
            // Either the club is dissolved or the other member is in it, and whoever came second was refused for that
            val sound = races.forall: (club, departed, entered) =>
              (departed == None && entered == Some(ClubGone)) ||
                (departed == Some(OthersRemain(club)) && entered == None)
            // In every race, one append landed between the other command's read and its append, which decided it again
            assertTrue(sound, Races.retried(signals) == races.size)
    )

  def reactions(database: Database): Spec[Any, Throwable] =
    val runner = StoreRunner(Announcing.model, store(database, Announcing.model))
    val smudged = StoreRunner(Announcing.broken, store(database, Announcing.broken))

    /** A telephone that takes every call. */
    val telephone = (_: Call) => ZIO.unit

    suite("Automations")(
      suite("The fixture's reactions on a store")(
        AnnouncingScenarios.reactions.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      test("a scenario whose automation throws in a later step is unreactable on a store, by the class of the throw"):
        smudged
          .run(AnnouncingScenarios.unreactable)
          .map(result => assertTrue(result == Result.Unreactable("AnnounceSmudged", "java.lang.IllegalStateException")))
      ,
      test("what a later step throws sets the event aside, again and again"):
        store(database, Announcing.broken).use: store =>
          for
            _ <- store.seed(librarian)((reachable :+ cardFor(alice, chess))*)
            card <- store.status.map(_.head)
            first <- store.step(announceSmudged, (Telephone = telephone)).either
            paused <- store.step(announceSmudged, (Telephone = telephone))
            _ <- TestClock.adjust(1.second)
            second <- store.step(announceSmudged, (Telephone = telephone)).either
          yield assertTrue(
            first match
              case Left(Unreactable(automation, position)) => automation == "AnnounceSmudged" && position == card
              case _                                       => false
            ,
            paused == Reaction.Idle,
            second == first
          )
      ,
      test("every step of a reaction reads the same state: what is appended between two of them is in neither"):
        val carol = MemberId("carol")
        // Bob's new number is what the third step would read, and carol what the first one and the second would
        val changed = List(introducing(bob, Some("9")), joining(carol, chess), introducing(carol, Some("3")))
        // The event that triggers it is read first, then the club's roster, and its memberships after the race
        interleaved(database, Announcing.model, amid = Some(3))(
          _.seed(librarian)(reachable*),
          _.seed(librarian)(changed*)
        ): store =>
          for
            raced <- store.step(announceBook, (Telephone = telephone))
            _ <- store.seed(librarian)(bookGiven(BookGiven(other, chess)))
            next <- store.step(announceBook, (Telephone = telephone))
          yield assertTrue(
            raced == Reaction.Called(Call(List("1", "2"), about = "1")),
            next == Reaction.Called(Call(List("1", "3", "9"), about = "2"))
          )
      ,
      test("what an automation's steps read isn't guarded: a change of it before its command appends is no conflict"):
        val history = founded ++ List(joined(Joined(bob)), borrowing(bob, book))
        interleaved(database, Announcing.model)(
          _.seed(librarian)(history*),
          // Bob isn't a stranger any more once the notice is appended
          _.seed(librarian)(joining(bob, chess))
        ): store =>
          for
            raced <- store.step(noticeStrangers)
            _ <- store.seed(librarian)(borrowing(bob, book))
            next <- store.step(noticeStrangers)
          yield assertTrue(
            raced match
              case Reaction.Issued(None, List(event)) => Automations.noticeOf(event).member == bob
              case _                                  => false
            ,
            next == Reaction.Skipped(None)
          )
    )
