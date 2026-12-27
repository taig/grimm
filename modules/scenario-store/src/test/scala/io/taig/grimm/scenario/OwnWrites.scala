package io.taig.grimm.scenario

import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.Profile
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.store.Store
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** Reading a row of an inline read model as a command left it, whatever happened to it since, as every store answers it
  * (ADR 0060).
  */
object OwnWrites:
  import Conformance.accepted
  import Inventory.*
  import io.taig.grimm.Fixture.*

  /** The inventory, with a command beside its own that records nothing. */
  val model = EventModel("OwnWrites")(
    events,
    constraints = EmptyTuple,
    commands = (limitedMove, peek),
    readModels = (ShelfMentions, AllMoves)
  )

  val moving: Move = Move(BookId("1"), front, back)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Store[Task, model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, model).use(body))

    /** Moves a book with `retries` retries, while another move lands before the first attempt can append, and a third
      * one after the command returned.
      */
    def outrun(name: String, retries: Int, retried: Int) =
      test(name):
        for
          interleave <- Ref.make[Task[Unit]](ZIO.unit)
          (record, recorded) <- Conformance.recording
          factory <- database
          raced = factory.map(BeforeAppend(_, interleave.getAndSet(ZIO.unit).flatten))
          result <- Conformance
            .store(ZIO.succeed(raced), model, Store.Settings(retries = retries), record)
            .use: store =>
              val another = store.seed(author)(bookMoved(BookMoved(BookId("2"), front, attic)))
              for
                _ <- interleave.set(another)
                moved <- store.execute(limitedMove)(moving, author).accepted
                _ <- another
                shelves <- ZIO.foreach(List(front, back))(store.get(ShelfMentions, _, after = moved))
                moves <- store.get(AllMoves, after = moved)
                now <- store.get(AllMoves)
              yield (shelves, moves, now)
          signals <- recorded
        yield assertTrue(result == (List(2, 1), 2, 3), Races.retried(signals) == retried)

    suite("Reading a row as a command left it")(
      on("a row that the command changed is answered without what changed it since"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          first <- store.execute(limitedMove)(moving, author).accepted
          second <- store.execute(limitedMove)(moving, author).accepted
          left <- store.get(ShelfMentions, front, after = first)
          leftNext <- store.get(ShelfMentions, front, after = second)
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 5)))
          now <- store.get(ShelfMentions, front)
        yield assertTrue(left == 2, leftNext == 3, now == 4),
      on("a global read model's one row is answered as the command left it"): store =>
        for
          first <- store.execute(limitedMove)(moving, author).accepted
          _ <- store.execute(limitedMove)(moving, author).accepted
          left <- store.get(AllMoves, after = first)
          now <- store.get(AllMoves)
        yield assertTrue(left == 1, now == 2),
      outrun("a command that decided again is answered with what its second attempt left", retries = 2, retried = 1),
      outrun(
        "a command that decided again under the store-wide lock is answered with what that attempt left",
        retries = 1,
        retried = 1
      ),
      outrun(
        "a command whose only attempt held the store-wide lock is answered with what it left",
        retries = 0,
        retried = 0
      ),
      on("a row that the command didn't change is answered as it is now"): store =>
        for
          moved <- store.execute(limitedMove)(moving, author).accepted
          missing <- store.get(ShelfMentions, attic, after = moved)
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(attic, 4)))
          built <- store.get(ShelfMentions, attic, after = moved)
        yield assertTrue(missing == 0, built == 1),
      on("after a command that recorded nothing, every row is answered as it is now"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          peeked <- store.execute(peek)(Borrow(MemberId("ada"), BookId("1"), front), author).accepted
          before <- store.get(ShelfMentions, front, after = peeked)
          _ <- store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back)))
          after <- store.get(ShelfMentions, front, after = peeked)
          moves <- store.get(AllMoves, after = peeked)
        yield assertTrue(before == 1, after == 2, moves == 1),
      test("it is the state that fetching the row answers if nothing happened in between, whatever the row holds"):
        import Returns.*
        Conformance
          .store(database, eight)
          .use: store =>
            for
              _ <- store.seed(author)(
                borrowed(Borrowed(MemberId("ada"), BookId("1"), Location(front))),
                bring(front, Some(MemberId("grace")))
              )
              brought <- store
                .execute(giveBack)(Returned(BookId("1"), front, Some(MemberId("ada"))), author)
                .accepted
              shelf <- store.get(ShelfReturns, front, after = brought)
              shelfNow <- store.get(ShelfReturns, front)
              returners <- store.get(ShelfReturners, front, after = brought)
              returnersNow <- store.get(ShelfReturners, front)
              everyone <- store.get(AllReturners, after = brought)
              everyoneNow <- store.get(AllReturners)
              last <- store.get(LastShelves, MemberId("ada"), after = brought)
              lastNow <- store.get(LastShelves, MemberId("ada"))
            yield assertTrue(
              shelf == 2,
              shelf == shelfNow,
              returners.members == Set(MemberId("ada"), MemberId("grace")),
              returners == returnersNow,
              everyone == everyoneNow,
              last == Location(front),
              last == lastNow
            )
      ,
      test("personal values are answered as the command left them, also once their subject was erased"):
        import Erasing.{author as _, *}
        Conformance
          .store(database, Erasing.model)
          .use: store =>
            val named = Profile(Revealed(ada, "Ada"), Some(Revealed(ada, "+44 20 7946 0001")))
            for
              introduced <- store.execute(reintroduce)(named, author).accepted
              left <- store.get(Directory, ada, after = introduced)
              fetched <- store.get(Directory, ada)
              _ <- store.execute(eraseMember)(MemberErased(ada), author).accepted
              _ <- store.settle
              leftErased <- store.get(Directory, ada, after = introduced)
              fetchedErased <- store.get(Directory, ada)
              shredded <- store.execute(reintroduce)(Profile(Shredded(ada), None), author).accepted
              leftShredded <- store.get(Directory, ada, after = shredded)
            yield assertTrue(
              left == Some(named),
              fetched == left,
              leftErased == left,
              fetchedErased == Some(Profile(Shredded(ada), Some(Shredded(ada)))),
              leftShredded == Some(Profile(Shredded(ada), None)),
              // What it keeps of the rows is in clear, so it is never printed
              !introduced.toString.contains("+44 20 7946 0001")
            )
    )
