package io.taig.grimm.scenario

import fs2.Stream
import io.taig.grimm.Clubs.*
import io.taig.grimm.Conflict
import io.taig.grimm.Fixture.Borrowed
import io.taig.grimm.Fixture.Location
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.scenario.ClubScenarios.*
import io.taig.grimm.scenario.Conformance.Database
import io.taig.grimm.scenario.Conformance.store
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Store
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** The part of the conformance suite about decisions that read in steps: the fixture's scenarios on a store, and races
  * with another writer, who changes what one of the steps read, and so perhaps what the next one reads by.
  */
object Steps:
  type Clubs = Store[Task, model.type]

  /** `backend`, running `between` right before its second read: another writer's append that lands after a decision's
    * first step was read, and before its second one is.
    */
  final class BeforeSecondRead(backend: Backend[Task], reads: Ref[Int], between: Task[Unit])
      extends Forwarding(backend):
    override def read(query: Query, after: Position, upTo: Position) =
      Stream.eval(reads.updateAndGet(_ + 1).flatMap(read => between.when(read == 2))) >>
        backend.read(query, after, upTo)

  /** What `execute` gives after `history`, if another writer appends `racing` once in the meantime: at the latest
    * point, between its read and its append, or, with `amid` it, between its first step and its second.
    */
  def race[A](database: Database, settings: Store.Settings, amid: Boolean = false)(history: Happened*)(
      racing: Happened*
  )(execute: Clubs => Task[A]): Task[A] =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      reads <- Ref.make(0)
      factory <- database
      between = interleave.getAndSet(ZIO.unit).flatten
      raced = factory.map: backend =>
        if amid then BeforeSecondRead(backend, reads, between) else BeforeAppend(backend, between)
      result <- Store[Task](model, raced, settings).use: store =>
        store.seed(librarian)(history*) *>
          interleave.set(store.seed(librarian)(racing*)) *> reads.set(0) *> execute(store)
    yield result

  def apply(database: Database): Spec[Any, Throwable] =
    val runner = StoreRunner(model, store(database, model))
    val once = Store.Settings(retries = 0)

    /** What executing gives that lost the race and may not decide again, and what it gives if it may. */
    def lost[A](history: Happened*)(racing: Happened*)(execute: Clubs => Task[A]): Task[(A, A)] =
      race(database, once)(history*)(racing*)(execute) <*>
        race(database, Store.Settings.default)(history*)(racing*)(execute)

    val quitting = (store: Clubs) => store.execute(quit)(Quit(alice), librarian)
    val lending = (store: Clubs) => store.execute(lend)(Lend(book, alice), librarian)

    suite("Reading in steps")(
      suite("The fixture's decisions on a store")(
        ClubScenarios.commands.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      test("a deletion conflicts with a change of what its second step read, and is decided again on it"):
        lost(founded*)(joining(bob, chess))(quitting).map: (conflicted, decided) =>
          assertTrue(conflicted == Left(Conflict(1)), decided == Left(OthersRemain(chess)))
      ,
      test("a deletion conflicts with a change of what its first step found, and then reads by what it finds now"):
        lost((founded :+ joining(bob, poetry))*)(joining(alice, poetry))(quitting).map: (conflicted, decided) =>
          assertTrue(conflicted == Left(Conflict(1)), decided == Left(OthersRemain(poetry)))
      ,
      test("a deletion conflicts with a change of what its third step read, by what its second one found"):
        lost(founded*)(borrowing(bob, other))(quitting).map: (conflicted, decided) =>
          assertTrue(conflicted == Left(Conflict(1)), decided == Left(BooksOut))
      ,
      test("a named model's steps are guarded as well: what is reached through something optional"):
        lost(founded*)(shelfGivenUp(ShelfGivenUp(front, chess)))(lending).map: (conflicted, decided) =>
          assertTrue(conflicted == Left(Conflict(1)), decided == Left(NotShared))
      ,
      test("a named model's steps are guarded as well: the holder of a constraint's value"):
        // Names only the club, and no projection handles it: the holder's own read alone selects it
        lost(founded*)(clubDissolved(ClubDissolved(chess)))(lending).map: (conflicted, decided) =>
          assertTrue(conflicted == Left(Conflict(1)), decided == Left(NotShared))
      ,
      test("a named model's steps are guarded as well: what is reached through each of several"):
        // Borrowed from another shelf, so that only the read of bob's loans selects it
        lost((founded :+ joining(bob, chess))*)(borrowed(Borrowed(bob, other, Location(back))))(lending).map:
          (conflicted, decided) => assertTrue(conflicted == Left(Conflict(1)), decided == Left(LimitReached(1)))
      ,
      test("a change of what was read by a key that was lost again doesn't conflict"):
        val history = founded ++ List(joining(alice, poetry), joining(bob, poetry), leaving(alice, poetry))
        race(database, once)(history*)(leaving(bob, poetry))(quitting).map: result =>
          assertTrue(result.map(_.events.map(_.eventType)) == Right(List("ClubDissolved", "LibraryLeft")))
      ,
      test("every step reads the same state: what is appended between two of them conflicts, and is in neither"):
        race(database, once, amid = true)(founded*)(joining(bob, chess))(quitting)
          .map(result => assertTrue(result == Left(Conflict(1))))
    )
