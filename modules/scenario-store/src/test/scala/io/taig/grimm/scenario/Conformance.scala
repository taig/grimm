package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Resource
import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Async
import io.taig.grimm.Bound
import io.taig.grimm.Bounds
import io.taig.grimm.Circle
import io.taig.grimm.Contains
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lockers
import io.taig.grimm.Lookup
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.Staff
import io.taig.grimm.Tag
import io.taig.grimm.command
import io.taig.grimm.global
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.rejection
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Status
import io.taig.grimm.store.Store
import io.taig.grimm.store.Timeout
import zio.Clock
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertNever
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*

/** The contract every backend keeps, as fixed interleavings of its operations, plus the fixture library's scenarios,
  * inline read models and read model versions run on a store over it. A backend passes when every test here passes on a
  * fresh database from `database`.
  */
object Conformance:
  /** A fresh database, empty and used by nothing else, which the factory opens as a backend any number of times: one
    * after another, as successive deploys do.
    */
  type Database = Task[Backend.Factory[Task]]

  def apply(database: Database): Spec[Any, Throwable] =
    suite("Conformance")(
      interleavings(Resource.eval(database).flatMap(_.backend)),
      scenarios(database),
      constraints(database),
      readModels(database),
      lookups(database),
      versions(database),
      catchUps(database),
      runners(database),
      Encrypted(database),
      Erased(database),
      signals(database),
      Automations(database),
      Ports(database)
    )

  /** A store of `model` over a fresh database from `database`. */
  def store[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      database: Database,
      model: X,
      settings: Store.Settings = Store.Settings.default
  ): Resource[Task, Store[Task, X]] =
    Resource.eval(database).flatMap(Store[Task](model, _, settings))

  /** An event of `eventType` with `tags` and the id `n`, so ids are unique unless a test repeats one on purpose. */
  def event(n: Long, eventType: String, tags: Tag*): NewEvent =
    NewEvent(UUID(0, n), eventType, version = 1, tags.toList, Json.obj(), Json.obj(), Instant.EPOCH)

  def item(types: String*)(tags: Tag*): QueryItem = QueryItem(NonEmptySet.of(types.head, types.tail*), tags.toSet)

  def query(items: QueryItem*): Query = Query.Items(NonEmptyList.fromListUnsafe(items.toList))

  val red: Tag = Tag("Colour", "red")
  val blue: Tag = Tag("Colour", "blue")

  def interleavings(acquire: Resource[Task, Backend[Task]]): Spec[Any, Throwable] =
    def on(name: String)(f: Backend[Task] => Task[TestResult]) = test(name)(acquire.use(f))

    suite("Backend")(
      on("an empty store's head is the start, and a read up to it returns nothing"): backend =>
        for
          head <- backend.head
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(head == Position.start, events.isEmpty),
      on("an append returns increasing positions in order, the last of them the new head"): backend =>
        for
          first <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "B")), condition = None)
          second <- backend.append(NonEmptyList.of(event(3, "A")), condition = None)
          head <- backend.head
          positions = first.toOption.toList.flatMap(_.toList) ++ second.toOption.toList.flatMap(_.toList)
        yield assertTrue(
          positions.size == 3,
          positions.map(_.value) == positions.map(_.value).sorted.distinct,
          positions.headOption.forall(_.value > Position.start.value),
          positions.lastOption.contains(head)
        ),
      on("a read is bounded by `after` exclusively and by `upTo` inclusively"): backend =>
        for
          appended <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "A"), event(3, "A")), condition = None)
          positions = appended.toOption.toList.flatMap(_.toList)
          middle <- backend.read(Query.All, positions(0), positions(1)).compile.toList
          all <- backend.read(Query.All, Position.start, positions(2)).compile.toList
        yield assertTrue(
          middle.map(_.id) == List(UUID(0, 2)),
          all.map(_.id) == List(UUID(0, 1), UUID(0, 2), UUID(0, 3))
        ),
      on("a read up to a head never returns what was appended after it"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          head <- backend.head
          _ <- backend.append(NonEmptyList.of(event(2, "A")), condition = None)
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(events.map(_.id) == List(UUID(0, 1))),
      on("a read returns what the query selects, as it was appended, in order"): backend =>
        val events =
          NonEmptyList.of(event(1, "A", red), event(2, "B", red), event(3, "A", blue), event(4, "A", red, blue))
        for
          _ <- backend.append(events, condition = None)
          head <- backend.head
          read = (query: Query) =>
            backend.read(query, Position.start, head).compile.toList.map(_.map(_.id.getLeastSignificantBits))
          redAs <- read(query(item("A")(red)))
          either <- read(query(item("B")(), item("A")(blue)))
          all <- read(Query.All)
          stored <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(
          redAs == List(1L, 4L),
          either == List(2L, 3L, 4L),
          all == List(1L, 2L, 3L, 4L),
          stored.map(event =>
            (event.id, event.eventType, event.version, event.tags, event.data, event.metadata, event.recorded)
          ) ==
            events.toList.map(event =>
              (event.id, event.eventType, event.version, event.tags, event.data, event.metadata, event.recorded)
            )
        )
      ,
      on("an unconditional append always appends"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          appended <- backend.append(NonEmptyList.of(event(2, "A")), condition = None)
        yield assertTrue(appended.isRight),
      on("a conditional append appends when nothing it selects came after its position"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A", red)), condition = None)
          head <- backend.head
          // Selected, but not after the head; after the head, but not selected
          _ <- backend.append(NonEmptyList.of(event(2, "B", red), event(3, "A", blue)), condition = None)
          appended <- backend.append(NonEmptyList.of(event(4, "A")), Some(AppendCondition(query(item("A")(red)), head)))
        yield assertTrue(appended.isRight),
      on("read, then a foreign append, then a conditional append: the conditional one conflicts and appends nothing"):
        backend =>
          val selected = query(item("A")(red))
          for
            head <- backend.head
            _ <- backend.read(selected, Position.start, head).compile.toList
            _ <- backend.append(NonEmptyList.of(event(1, "A", red)), condition = None)
            before <- backend.head
            appended <- backend.append(NonEmptyList.of(event(2, "B")), Some(AppendCondition(selected, head)))
            after <- backend.head
          yield assertTrue(appended == Left(Backend.Conflict), before == after)
      ,
      test("of a decision on A and one on A + B, appended at once, exactly one succeeds"):
        // Overlapping, unequal boundaries: each appends an event the other's condition selects
        val onA = AppendCondition(query(item("A")()), Position.start)
        val onAB = AppendCondition(query(item("A")(), item("B")()), Position.start)
        val race = acquire.use: backend =>
          for
            results <- backend
              .append(NonEmptyList.of(event(1, "A")), Some(onA))
              .zipPar(backend.append(NonEmptyList.of(event(2, "A"), event(3, "B")), Some(onAB)))
            head <- backend.head
            stored <- backend.read(Query.All, Position.start, head).compile.toList
          yield (List(results._1, results._2).count(_.isRight), stored.size)
        ZIO
          .foreach(List.range(0, 100))(_ => race)
          .map(runs => assertTrue(runs.forall((succeeded, stored) => succeeded == 1 && (stored == 1 || stored == 2))))
      ,
      on("each event keeps the version it was appended at, and a query selects every version"): backend =>
        val events = NonEmptyList.of(event(1, "A", red).copy(version = 1), event(2, "A", red).copy(version = 3))
        for
          appended <- backend.append(events, condition = None)
          head <- backend.head
          selected <- backend.read(query(item("A")(red)), Position.start, head).compile.toList
          // After the event at version 1, the one at version 3 is what a condition selects
          first = appended.toOption.fold(Position.start)(_.head)
          conflicting <- backend.append(
            NonEmptyList.of(event(3, "B")),
            Some(AppendCondition(query(item("A")(red)), first))
          )
        yield assertTrue(
          selected.map(event => (event.id, event.version)) == List(UUID(0, 1) -> 1, UUID(0, 2) -> 3),
          conflicting == Left(Backend.Conflict)
        )
      ,
      on("a bare tag is stored and matched like a valued one"): backend =>
        val rare = Tag("Rare", None)
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A", rare, red), event(2, "A", red)), condition = None)
          head <- backend.head
          marked <- backend.read(query(item("A")(rare)), Position.start, head).compile.toList
        yield assertTrue(marked.map(event => (event.id, event.tags)) == List(UUID(0, 1) -> List(rare, red)))
      ,
      on("an id that is stored already is a defect, and nothing is appended"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- backend.append(NonEmptyList.of(event(2, "A"), event(1, "A")), condition = None).exit
          head <- backend.head
          stored <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), stored.size == 1),
      on("an id that is stored already is a defect even when the condition selects an event"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- backend
            .append(NonEmptyList.of(event(1, "A")), Some(AppendCondition(query(item("A")()), Position.start)))
            .exit
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1)))),
      on("an id repeated within one append is a defect, and nothing is appended"): backend =>
        for
          failed <- backend.append(NonEmptyList.of(event(1, "A"), event(1, "B")), condition = None).exit
          head <- backend.head
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), head == Position.start),
      on("an automation registers at the head, and registering it again keeps its checkpoint"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "A")), condition = None)
          head <- backend.head
          _ <- backend.registerAutomation("Notify")
          _ <- backend.append(NonEmptyList.of(event(3, "A")), condition = None)
          _ <- backend.registerAutomation("Notify")
          registered <- backend.automations
        yield assertTrue(registered == List(Backend.Registration("Notify", head, failure = None))),
      on("an automation's checkpoint moves only from where it is expected, which clears its failure"): backend =>
        for
          appended <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "A")), condition = None)
          positions = appended.toOption.toList.flatMap(_.toList)
          _ <- backend.registerAutomation("Notify")
          head <- backend.head
          failure = Backend.Failure(head, "java.lang.IllegalStateException")
          _ <- backend.failAutomation("Notify", failure)
          failed <- backend.automations
          stale <- backend.advanceAutomation("Notify", positions(0), positions(1))
          unknown <- backend.advanceAutomation("Other", Position.start, positions(1))
          _ <- backend.append(NonEmptyList.of(event(3, "A")), condition = None)
          moved <- backend.advanceAutomation("Notify", head, Position(head.value + 1))
          registered <- backend.automations
        yield assertTrue(
          failed.flatMap(_.failure) == List(failure),
          !stale,
          !unknown,
          moved,
          registered == List(Backend.Registration("Notify", Position(head.value + 1), failure = None))
        ),
      on("an automation registered again once it was unregistered starts at the head"): backend =>
        for
          _ <- backend.registerAutomation("Notify")
          _ <- backend.registerAutomation("Translate")
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          head <- backend.head
          _ <- backend.unregisterAutomation("Notify")
          unregistered <- backend.automations
          _ <- backend.registerAutomation("Notify")
          registered <- backend.automations
        yield assertTrue(
          unregistered.map(_.name) == List("Translate"),
          registered.sortBy(_.name) == List(
            Backend.Registration("Notify", head, failure = None),
            Backend.Registration("Translate", Position.start, failure = None)
          )
        )
    )

  def scenarios(database: Database): Spec[Any, Throwable] =
    import LibraryScenarios.library
    val runner = StoreRunner(library, store(database, library))
    val greetings = StoreRunner(Greetings.model, store(database, Greetings.model))
    suite("The fixture library on a store")(
      (LibraryScenarios.commands.map(scenario =>
        test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ) ++ Greetings.commands.map(scenario =>
        test(scenario.title)(greetings.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ))*
    )

  def constraints(database: Database): Spec[Any, Throwable] =
    val lockers = StoreRunner(Lockers.model, store(database, Lockers.model))
    val staff = StoreRunner(Staff.model, store(database, Staff.model))
    suite("The fixture's constraints on a store")(
      (LockerScenarios.commands.map(scenario =>
        test(scenario.title)(lockers.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ) ++ StaffScenarios.commands.map(scenario =>
        test(scenario.title)(staff.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ))*
    )

  def readModels(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*
    def on(name: String)(f: Store[Task, Inventory.model.type] => Task[TestResult]) =
      test(name)(store(database, Inventory.model).use(f))

    suite("Inline read models")(
      on("a command's events are in the rows of every inline read model when execute returns"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), shelfBuilt(ShelfBuilt(back, 4)))
          moved <- store.execute(Inventory.limitedMove)(Move(BookId("1"), front, back), author)
          atFront <- store.get(ShelfMentions, front)
          atBack <- store.get(ShelfMentions, back)
          moves <- store.get(AllMoves)
        yield assertTrue(moved.isRight, atFront == 2, atBack == 2, moves == 1),
      on("a row no event was folded into holds the projection's initial state"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          attic <- store.get(ShelfMentions, ShelfId("attic"))
          moves <- store.get(AllMoves)
        yield assertTrue(attic == 0, moves == 0),
      on("a decision reads a global projection, folded from every event it handles"): store =>
        val moving = Move(BookId("1"), front, back)
        for
          first <- store.execute(Inventory.limitedMove)(moving, author)
          second <- store.execute(Inventory.limitedMove)(moving.copy(from = back, to = front), author)
          third <- store.execute(Inventory.limitedMove)(moving, author)
          moves <- store.get(AllMoves)
        yield assertTrue(first.isRight, second.isRight, third == Left(TooManyMoves), moves == 2)
      ,
      on("a failing fold rolls the whole append back, as a defect naming the version and the position"): store =>
        val moving = Move(BookId("2"), front, back)
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          // The last event divides by a capacity of zero, so the ones before it are rolled back with it
          failed <- store
            .seed(author)(bookMoved(BookMoved(BookId("1"), back, front)), shelfBuilt(ShelfBuilt(attic, 0)))
            .exit
          atBack <- store.get(ShelfMentions, back)
          density <- store.get(ShelfDensity, front)
          // The decision folds the event store itself: two more moves are allowed only if the first one is gone
          first <- store.execute(Inventory.limitedMove)(moving, author)
          second <- store.execute(Inventory.limitedMove)(moving, author)
          after <- store.get(ShelfMentions, back)
        yield assertTrue(
          failed match
            case Exit.Failure(cause) =>
              cause.failureOption.exists:
                case Defect.Unfoldable(id, position, _) => id == ReadModel.Id("Density", 2) && position.value > 0
                case _                                  => false
            case Exit.Success(_) => false
          ,
          atBack == 0,
          density == 25,
          first.isRight,
          second.isRight,
          after == 2
        )
      ,
      on("each event folds exactly once into each row it routes to, within one append and across appends"): store =>
        for
          _ <- store.seed(author)(
            shelfBuilt(ShelfBuilt(front, 4)),
            bookMoved(BookMoved(BookId("1"), front, back)),
            bookMoved(BookMoved(BookId("1"), back, front))
          )
          // Within one shelf, the move carries the shelf's tag once
          _ <- store.seed(author)(bookMoved(BookMoved(BookId("2"), front, front)))
          atFront <- store.get(ShelfMentions, front)
          atBack <- store.get(ShelfMentions, back)
          moves <- store.get(AllMoves)
        yield assertTrue(atFront == 4, atBack == 2, moves == 3)
    )

  def lookups(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Visitors.*
    def on(name: String)(f: Store[Task, Visitors.model.type] => Task[TestResult]) =
      test(name)(store(database, Visitors.model).use(f))

    suite("Lookups")(
      on("a list answers every row whose value equals the argument, in the order of their keys"): store =>
        for
          _ <- store.seed(author)(visit(bob, front), visit(ada, back), visit(cleo, front), lend(dora))
          atFront <- store.lookup(Visited.lastAt)(front)
          atBack <- store.lookup(Visited.lastAt)(back)
          atAttic <- store.lookup(Visited.lastAt)(attic)
        yield assertTrue(
          atFront == List(
            (key = bob, state = Visits(0, Some(Location(front)))),
            (key = cleo, state = Visits(0, Some(Location(front))))
          ),
          atBack.map(_.key) == List(ada),
          atAttic.isEmpty
        ),
      on("a value inside an absent Option matches no argument"): store =>
        for
          _ <- store.seed(author)(lend(dora), visit(ada, front))
          lent <- store.lookup(Visited.byLoans)(1)
          atFront <- store.lookup(Visited.lastAt)(front)
        yield assertTrue(lent.map(_.key) == List(dora), atFront.map(_.key) == List(ada)),
      on("a lookup of several filters answers the rows that match all of them"): store =>
        for
          _ <- store.seed(author)(visit(ada, front), visit(bob, front), lend(bob), visit(cleo, back))
          found <- store.lookup(Visited.onlyAt)((front, 1))
          none <- store.lookup(Visited.onlyAt)((back, 1))
        yield assertTrue(found.map(_.key) == Some(bob), none.isEmpty),
      on("a single lookup that finds two rows is a defect"): store =>
        for
          _ <- store.seed(author)(visit(ada, front), visit(bob, front), lend(bob), lend(ada))
          failed <- store.lookup(Visited.onlyAt)((front, 1)).exit
        yield assertTrue(failed == Exit.fail(Defect.Ambiguous(ReadModel.Id("Visiting", 1), "onlyAt"))),
      on("an inline read model's lookups reflect a command's events when execute returns"): store =>
        for
          _ <- store.seed(author)(lend(ada))
          returned <- store.execute(giveBack)(Returned(BookId("1"), back, Some(ada)), author)
          atBack <- store.lookup(Visited.lastAt)(back)
        yield assertTrue(returned.isRight, atBack.map(_.key) == List(ada)),
      on("a range lookup answers the rows whose value lies within the bounds, each bound inclusive or exclusive"):
        store =>
          for
            _ <- store
              .seed(author)(lend(ada), lend(ada), lend(bob), lend(dora), lend(dora), lend(dora), visit(cleo, back))
            halfOpen <- store.lookup(Visited.loansWithin)(Bounds.between(1, 3))
            halfClosed <- store.lookup(Visited.loansWithin)(Bounds(Some(Bound.exclusive(1)), Some(Bound.inclusive(3))))
            unbounded <- store.lookup(Visited.loansWithin)(Bounds())
            none <- store.lookup(Visited.loansWithin)(Bounds.atMost(0))
          yield assertTrue(
            halfOpen.map(_.key) == List(ada, bob),
            halfClosed.map(_.key) == List(ada, dora),
            unbounded.map(_.key) == List(ada, bob, cleo, dora),
            none.map(_.key) == List(cleo)
          )
      ,
      on("a membership lookup answers the rows whose collection holds the argument"): store =>
        for
          _ <- store.seed(author)(
            give(front, ada, bob),
            give(back, bob),
            give(attic, cleo)
          )
          byBob <- store.lookup(Donations.donatedBy)(bob)
          byDora <- store.lookup(Donations.donatedBy)(dora)
        yield assertTrue(byBob.map(_.key) == List(back, front), byDora.isEmpty),
      on("an ordered lookup answers in the order of the value, ties in the order of the keys, both in its direction"):
        store =>
          for
            _ <- store.seed(author)(lend(ada), lend(ada), lend(bob), lend(eve), lend(dora), lend(dora), lend(dora))
            most <- store.lookup(Visited.mostLoans)((), Page(size = 10))
          yield assertTrue(most.rows.map(_.key) == List(dora, ada, eve, bob), most.next.isEmpty)
      ,
      on("rows without a value to order by come last in either direction, in the order of their keys"): store =>
        for
          _ <- store.seed(author)(lend(ada), visit(bob, front), visit(cleo, back), lend(dora), lend(eve))
          ascending <- store.lookup(Visited.byShelf)(())
          descending <- store.lookup(Visited.byShelfDescending)(())
        yield assertTrue(
          ascending.map(_.key) == List(cleo, bob, ada, dora, eve),
          descending.map(_.key) == List(bob, cleo, eve, dora, ada)
        ),
      on("a paged lookup answers one page at a time, each past the cursor of the one before, printed and parsed back"):
        store =>
          for
            _ <- store.seed(author)(lend(ada), lend(ada), lend(bob), lend(eve), lend(dora), lend(dora), lend(dora))
            _ <- store.seed(author)(visit(cleo, back))
            first <- store.lookup(Visited.mostLoans)((), Page(size = 2))
            printed = first.next.map(_.print)
            second <- store.lookup(Visited.mostLoans)((), Page(size = 2, printed.flatMap(Cursor.parse)))
            third <- store.lookup(Visited.mostLoans)((), Page(size = 2, second.next))
          yield assertTrue(
            first.rows.map(_.key) == List(dora, ada),
            second.rows.map(_.key) == List(eve, bob),
            third.rows.map(_.key) == List(cleo),
            third.next.isEmpty
          )
      ,
      on("a lookup of a global read model answers its one row, a page at a time"): store =>
        for
          _ <- store.seed(author)(lend(ada), lend(bob))
          lent <- store.lookup(Tally.lent)(Bounds.atLeast(2), Page(size = 1))
          none <- store.lookup(Tally.lent)(Bounds.atLeast(3), Page(size = 1))
        yield assertTrue(lent == Paged(List((key = (), state = Visits(2, None))), next = None), none.rows.isEmpty),
      on("a cursor that doesn't point into the lookup it is given to is a defect"): store =>
        for
          _ <- store.seed(author)(lend(ada), lend(ada), lend(bob))
          first <- store.lookup(Visited.mostLoans)((), Page(size = 1))
          cursor = first.next
          global <- store.lookup(Tally.lent)(Bounds(), Page(size = 1, cursor)).exit
          keyless <- store.lookup(Visited.mostLoans)((), Page(size = 1, Cursor.parse(""))).exit
          followed <- store.lookup(Visited.mostLoans)((), Page(size = 1, cursor))
        yield assertTrue(
          global == Exit.fail(Defect.ForeignCursor(ReadModel.Id("Tally", 1), "lent")),
          keyless == Exit.fail(Defect.ForeignCursor(ReadModel.Id("Visiting", 1), "mostLoans")),
          followed.rows.map(_.key) == List(bob)
        ),
      on("a page of fewer than one row is a defect"): store =>
        store
          .lookup(Visited.mostLoans)((), Page(size = 0))
          .exit
          .map: failed =>
            assertTrue(failed == Exit.fail(Defect.Unpageable(0))),
      test("date-times range, equal and order chronologically to the microsecond, whatever their fraction digits"):
        import Agreement.*
        def at(item: String, start: Option[String]) =
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, start.map(Instant.parse)))
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("a", Some("2024-01-01T10:00:00Z")),
              at("b", Some("2024-01-01T10:00:00.500Z")),
              // Ties `a` to the microsecond
              at("c", Some("2024-01-01T10:00:00.000000500Z")),
              at("d", Some("2024-01-01T09:59:59.999999999Z")),
              at("e", None),
              at("f", Some("2024-01-01T10:00:00.250Z"))
            )
            first <- store.lookup(Labelled.startAscending)((), Page(size = 2))
            second <- store
              .lookup(Labelled.startAscending)((), Page(size = 2, first.next.map(_.print).flatMap(Cursor.parse)))
            third <- store.lookup(Labelled.startAscending)((), Page(size = 2, second.next))
            descending <- store.lookup(Labelled.startDescending)((), Page(size = 10))
            within <- store.lookup(Labelled.startWithin)(
              Bounds.between(Instant.parse("2024-01-01T10:00:00Z"), Instant.parse("2024-01-01T10:00:00.500Z"))
            )
            above <- store.lookup(Labelled.startWithin)(Bounds.above(Instant.parse("2024-01-01T10:00:00Z")))
            equal <- store.lookup(Labelled.startsAt)(Instant.parse("2024-01-01T10:00:00.000000999Z"))
            incomparable <- store.lookup(Labelled.startsAt)(Instant.parse("+10000-01-01T00:00:00Z")).either
          yield assertTrue(
            keys(first.rows ++ second.rows ++ third.rows) == List("d", "a", "c", "f", "b", "e"),
            third.next.isEmpty,
            keys(descending.rows) == List("b", "f", "c", "a", "d", "e"),
            keys(within) == List("a", "c", "f"),
            keys(above) == List("b", "f"),
            keys(equal) == List("a", "c"),
            incomparable.left.toOption.collect { case refused: Defect.Incomparable => refused.lookup } == Some(
              "startsAt"
            )
          )
      ,
      test("a nearness lookup finds the points within a circle, nearest first, ties in the order of their keys"):
        import Agreement.*
        val berlin = Point(52.520008, 13.404954)
        def at(item: String, place: Option[Point]) =
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, None, place))
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("hamburg", Some(Point(53.551086, 9.993682))),
              at("potsdam", Some(Point(52.390569, 13.064473))),
              at("berlin", Some(berlin)),
              at("munich", Some(Point(48.135125, 11.581981))),
              at("nowhere", None),
              // Ties Berlin
              at("alexanderplatz", Some(berlin))
            )
            within <- store.lookup(Placed.nearby)(Circle(berlin, meters = 300_000))
            around = Circle(berlin, meters = 600_000)
            first <- store.lookup(Placed.nearbySized)((0, around), Page(size = 2))
            second <- store
              .lookup(Placed.nearbySized)((0, around), Page(size = 2, first.next.map(_.print).flatMap(Cursor.parse)))
            third <- store.lookup(Placed.nearbySized)((0, around), Page(size = 2, second.next))
            exactly <- store.lookup(Placed.nearby)(Circle(berlin, meters = 0))
            none <- store.lookup(Placed.nearby)(Circle(berlin, meters = -1))
            everywhere <- store.lookup(Placed.nearby)(Circle(Point(-52.520008, -166.595046), meters = 30_000_000))
          yield assertTrue(
            keys(within) == List("alexanderplatz", "berlin", "potsdam", "hamburg"),
            keys(first.rows ++ second.rows ++ third.rows) ==
              List("alexanderplatz", "berlin", "potsdam", "hamburg", "munich"),
            third.next.isEmpty,
            keys(exactly) == List("alexanderplatz", "berlin"),
            none.isEmpty,
            keys(everywhere).toSet == Set("alexanderplatz", "berlin", "potsdam", "hamburg", "munich"),
            keys(everywhere).takeRight(2) == List("alexanderplatz", "berlin")
          )
      ,
      test("an overlap lookup finds the spans that overlap the bounds, and an empty span or empty bounds none"):
        import Agreement.*
        def at(item: String, from: String, until: String) =
          val slot = Slot(Instant.parse(s"2024-01-01T$from"), Instant.parse(s"2024-01-01T$until"))
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, None, None, Some(slot)))
        def time(at: String) = Instant.parse(s"2024-01-01T$at")
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("morning", "09:00:00Z", "10:00:00Z"),
              at("late", "09:30:00Z", "11:00:00Z"),
              at("empty", "10:00:00Z", "10:00:00Z"),
              at("inverted", "11:00:00Z", "10:00:00Z"),
              // Empty once truncated to the microsecond
              at("instant", "10:00:00.000000100Z", "10:00:00.000000900Z")
            )
            during <- store.lookup(Placed.during)(Bounds.at(time("09:45:00Z")))
            ending <- store.lookup(Placed.during)(Bounds.at(time("10:00:00Z")))
            after <- store.lookup(Placed.during)(Bounds(lower = Some(Bound.exclusive(time("10:00:00Z")))))
            before <- store.lookup(Placed.during)(Bounds.below(time("09:00:00Z")))
            starting <- store.lookup(Placed.during)(Bounds.atMost(time("09:00:00Z")))
            backwards <- store.lookup(Placed.during)(
              Bounds(Some(Bound.inclusive(time("10:30:00Z"))), Some(Bound.inclusive(time("10:00:00Z"))))
            )
            nothing <- store.lookup(Placed.during)(Bounds.between(time("09:45:00Z"), time("09:45:00Z")))
            always <- store.lookup(Placed.during)(Bounds())
            paged <- store.lookup(Placed.duringByStart)((0, Bounds()), Page(size = 1))
            incomparable <- store.lookup(Placed.during)(Bounds.at(Instant.parse("+10000-01-01T00:00:00Z"))).either
          yield assertTrue(
            keys(during) == List("late", "morning"),
            keys(ending) == List("late"),
            keys(after) == List("late"),
            before.isEmpty,
            keys(starting) == List("morning"),
            backwards.isEmpty,
            nothing.isEmpty,
            keys(always) == List("late", "morning"),
            keys(paged.rows) == List("late"),
            incomparable.left.toOption.collect { case refused: Defect.Incomparable => refused.lookup } == Some("during")
          )
      ,
      test("a read model that ranges over or orders by a value that isn't a scalar refuses to start"):
        database.flatMap: factory =>
          Store[Task](Visitors.unorderable, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Unorderable(ReadModel.Id("Visiting", 1), "byPlace", List("last"))))
      ,
      test("a read model whose columns can't be named apart, not in 63 bytes, or not at all, refuses to start"):
        import Defect.Unnameable.Reason
        database.flatMap: factory =>
          for
            shared <- Store[Task](Visitors.Unnameable.shared, factory).use_.exit
            long <- Store[Task](Visitors.Unnameable.long, factory).use_.exit
            root <- Store[Task](Visitors.Unnameable.root, factory).use_.exit
          yield assertTrue(
            shared == Exit.fail(
              Defect.Unnameable(ReadModel.Id("Places", 1), "shelf", Reason.Taken(ReadModel.Id("Places", 1)))
            ),
            root == Exit.fail(Defect.Unnameable(ReadModel.Id("Loans", 1), "", Reason.Empty)),
            long == Exit.fail(
              Defect.Unnameable(ReadModel.Id("Visiting", 1), "visiting_v1_lookup_" + "by_loans" * 6, Reason.TooLong)
            )
          )
      ,
      test("read models whose tables, views or indexes share a name or exceed 63 bytes refuse to start"):
        import Defect.Unnameable.Reason
        database.flatMap: factory =>
          for
            colliding <- Store[Task](Visitors.Unnameable.colliding, factory).use_.exit
            snaked <- Store[Task](Visitors.Unnameable.snaked, factory).use_.exit
            tall <- Store[Task](Visitors.Unnameable.tall, factory).use_.exit
          yield assertTrue(
            colliding == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("VisitingV1", 1),
                "view_visiting_v1",
                Reason.Taken(ReadModel.Id("ViewVisiting", 1))
              )
            ),
            snaked == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("Visiting", 1),
                "visiting_v1_lookup_by_shelf",
                Reason.Taken(ReadModel.Id("Visiting", 1))
              )
            ),
            tall == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("Visiting" * 7, 1),
                "view_" + List.fill(7)("visiting").mkString("_"),
                Reason.TooLong
              )
            )
          )
      ,
      test("read models named after Grimm's own tables start and serve"):
        database.flatMap: factory =>
          Store[Task](Visitors.Unnameable.internal, factory)
            .use(store => store.seed(author)(lend(ada)) *> store.get(Visitors.Unnameable.EventLoans, ada))
            .map(loans => assertTrue(loans == 1))
      ,
      test("a read model with two filters that read one path through different schemas refuses to start"):
        database.flatMap: factory =>
          Store[Task](Visitors.Unnameable.conflicting, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Conflicting(ReadModel.Id("Visiting", 1), List("last"))))
      ,
      test("a read model that reads one path as a point and as a value, or as two different spans, refuses to start"):
        database.flatMap: factory =>
          for
            point <- Store[Task](Kinds.pointAndValue, factory).use_.exit
            spans <- Store[Task](Kinds.swapped, factory).use_.exit
          yield assertTrue(
            point == Exit.fail(Defect.Conflicting(ReadModel.Id("Labelling", 1), List("place"))),
            spans == Exit.fail(Defect.Conflicting(ReadModel.Id("Labelling", 1), List("slot")))
          )
      ,
      test("a changed lookup without a version bump refuses to start"):
        database.flatMap: factory =>
          for
            _ <- Store[Task](Visitors.model, factory).use(_.seed(author)(visit(ada, front)))
            refused <- Store[Task](Visitors.relooked, factory).use_.exit
          yield assertTrue(refused == Exit.fail(Defect.Unversioned(NonEmptyList.one(ReadModel.Id("Visiting", 1)))))
    )

  def versions(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*
    import Inventory.Versions.*

    /** The versions of the read model `name` stored in the database `factory` opens, and whether each is current. */
    def stored(factory: Backend.Factory[Task], name: String): Task[List[(ReadModel.Id, Boolean)]] =
      factory.backend.use(_.versions).map(_.filter(_.id.name == name).map(version => version.id -> version.current))

    def on(name: String)(f: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(f))

    suite("Read model versions")(
      on("a read model whose declaration changed without a version bump refuses to start, and its rows stay"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            refused <- Store[Task](unbumped, factory).use_.exit
            mentions <- Store[Task](Inventory.model, factory).use(_.get(ShelfMentions, front))
          yield assertTrue(
            refused == Exit.fail(Defect.Unversioned(NonEmptyList.one(ReadModel.Id("Mentions", 1)))),
            mentions == 1
          )
      ,
      on("a version bump builds the new version from the start before the store serves, and drops the old one"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use:
              _.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
            (atFront, atBack) <- Store[Task](bumped, factory).use: store =>
              store.get(TenfoldMentions, front) <*> store.get(TenfoldMentions, back)
            versions <- stored(factory, "Mentions")
          yield assertTrue(atFront == 20, atBack == 10, versions == List(ReadModel.Id("Mentions", 2) -> true))
      ,
      on("a rollback to a lower version rebuilds it, with the events appended while the higher one was current"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            _ <- Store[Task](bumped, factory).use(_.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))))
            (atFront, atBack) <- Store[Task](Inventory.model, factory).use: store =>
              store.get(ShelfMentions, front) <*> store.get(ShelfMentions, back)
            versions <- stored(factory, "Mentions")
          yield assertTrue(atFront == 2, atBack == 1, versions == List(ReadModel.Id("Mentions", 1) -> true))
      ,
      on("a stored version left behind while it wasn't declared is caught up to the head before the store serves"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            _ <- Store[Task](undeclared, factory).use(_.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))))
            (atFront, atBack) <- Store[Task](Inventory.model, factory).use: store =>
              store.get(ShelfMentions, front) <*> store.get(ShelfMentions, back)
          yield assertTrue(atFront == 2, atBack == 1)
      ,
      on("a stored read model the event model doesn't declare is reported, and kept as it is"): factory =>
        for
          _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
          signals <- Ref.make(List.empty[Signal])
          _ <- Store[Task](undeclared, factory, signals = signal => signals.update(_ :+ signal)).use_
          reported <- signals.get
          versions <- stored(factory, "Mentions")
        yield assertTrue(
          reported.contains(Signal.Startup.Undeclared(ReadModel.Id("Mentions", 1))),
          versions == List(ReadModel.Id("Mentions", 1) -> true)
        ),
      on("acquiring reports each version it made current, and only those"): factory =>
        for
          signals <- Ref.make(List.empty[Signal])
          record = (signal: Signal) => signals.update(_ :+ signal)
          _ <- Store[Task](Inventory.model, factory, signals = record).use_
          first <- signals.getAndSet(Nil)
          _ <- Store[Task](bumped, factory, signals = record).use_
          second <- signals.get
        yield assertTrue(
          first.toSet == Set(ReadModel.Id("Mentions", 1), ReadModel.Id("Moves", 1), ReadModel.Id("Density", 2))
            .map(Signal.Startup.Built(_)),
          second == List(Signal.Startup.Built(ReadModel.Id("Mentions", 2)))
        ),
      on("a signal handler that fails doesn't fail acquiring"): factory =>
        Store[Task](Inventory.model, factory, signals = _ => ZIO.fail(new IllegalStateException("handler")))
          .use(_.get(AllMoves))
          .map(moves => assertTrue(moves == 0))
    )

  /** A store of `model` over a fresh database, and a backend of its read models over the same database, as another
    * node's: the store writes events as the application does, and the backend is what the test drives.
    */
  def deployed[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](database: Database, model: X)(
      f: (Store[Task, X], Backend[Task]) => Task[TestResult]
  ): Task[TestResult] =
    database.flatMap: factory =>
      (Store[Task](model, factory), factory.backend(Store.readModels(model))).tupled.use(f.tupled)

  def catchUps(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Deliveries.*

    def on(name: String)(f: (Store[Task, Deliveries.model.type], Backend[Task]) => Task[TestResult]) =
      test(name)(deployed(database, Deliveries.model)(f))

    /** The position of every event stored, in order. */
    def positions(backend: Backend[Task]): Task[List[Position]] =
      backend.head.flatMap(head => backend.read(Query.All, Position.start, head).map(_.position).compile.toList)

    suite("Async read models")(
      on("an append leaves an async read model as it was, and a catch-up folds it and moves its checkpoint along"):
        (store, backend) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
            head <- backend.head
            before <- backend.get(Mentions.id, List("front"))
            caughtUp <- backend.catchUp(mentions, Position.start, head, maxBatch = 10)
            atFront <- backend.get(Mentions.id, List("front"))
            atBack <- backend.get(Mentions.id, List("back"))
            checkpoint <- backend.checkpoint(Mentions.id)
          yield assertTrue(
            before.isEmpty,
            caughtUp.contains(head),
            atFront.contains(Json.fromInt(2)),
            atBack.contains(Json.fromInt(1)),
            checkpoint.contains(head)
          )
      ,
      on("a catch-up folds at most its batch of events, and moves its checkpoint to the last of them"):
        (store, backend) =>
          for
            _ <- store.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              shelfBuilt(ShelfBuilt(back, 4)),
              bookMoved(BookMoved(BookId("1"), front, back))
            )
            stored <- positions(backend)
            head <- backend.head
            first <- backend.catchUp(mentions, Position.start, head, maxBatch = 2)
            halfway <- backend.get(Mentions.id, List("front"))
            second <- first.traverse(backend.catchUp(mentions, _, head, maxBatch = 2))
            atFront <- backend.get(Mentions.id, List("front"))
            atBack <- backend.get(Mentions.id, List("back"))
          yield assertTrue(
            first == stored.lift(1),
            halfway.contains(Json.fromInt(1)),
            second.flatten.contains(head),
            atFront.contains(Json.fromInt(2)),
            atBack.contains(Json.fromInt(2))
          )
      ,
      on("a catch-up moves its checkpoint to where it was asked to, even if it handles nothing up to there"):
        (store, backend) =>
          for
            _ <- store.seed(author)(joined(Joined(MemberId("ada"))))
            head <- backend.head
            caughtUp <- backend.catchUp(mentions, Position.start, head, maxBatch = 10)
            checkpoint <- backend.checkpoint(Mentions.id)
          yield assertTrue(head.value > Position.start.value, caughtUp.contains(head), checkpoint.contains(head))
      ,
      on("a catch-up from a checkpoint that moved since folds nothing and leaves the checkpoint where it is"):
        (store, backend) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            first <- backend.head
            _ <- backend.catchUp(mentions, Position.start, first, maxBatch = 10)
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            head <- backend.head
            // A node that read the checkpoint before the first catch-up, and only now gets to fold
            stale <- backend.catchUp(mentions, Position.start, head, maxBatch = 10)
            atFront <- backend.get(Mentions.id, List("front"))
            checkpoint <- backend.checkpoint(Mentions.id)
          yield assertTrue(stale.isEmpty, atFront.contains(Json.fromInt(1)), checkpoint.contains(first))
      ,
      on("a catch-up past the head is a defect, and moves nothing"): (store, backend) =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          head <- backend.head
          beyond = Position(head.value + 1000)
          refused <- backend.catchUp(mentions, Position.start, beyond, maxBatch = 10).exit
          checkpoint <- backend.checkpoint(Mentions.id)
        yield assertTrue(refused == Exit.fail(Defect.BeyondHead(beyond, head)), checkpoint.contains(Position.start)),
      test("a failure recorded for a version is visible from every node, and its next advance clears it"):
        database.flatMap: factory =>
          val node = factory.backend(Store.readModels(Deliveries.model))
          (Store[Task](Deliveries.model, factory), node, node).tupled.use: (store, failing, other) =>
            def failure = other.versions.map(_.find(_.id == Mentions.id).flatMap(_.failure))
            for
              _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
              head <- failing.head
              _ <- failing.fail(Mentions.id, Backend.Failure(head, "java.lang.ArithmeticException"))
              recorded <- failure
              _ <- failing.catchUp(mentions, Position.start, head, maxBatch = 10)
              cleared <- failure
            yield assertTrue(
              recorded == Some(Backend.Failure(head, "java.lang.ArithmeticException")),
              cleared.isEmpty
            )
      ,
      test("a recovered failure is cleared on every node, and the checkpoint stays where it was"):
        database.flatMap: factory =>
          val node = factory.backend(Store.readModels(Deliveries.model))
          (Store[Task](Deliveries.model, factory), node, node).tupled.use: (store, failing, other) =>
            def failure = other.versions.map(_.find(_.id == Mentions.id).flatMap(_.failure))
            for
              _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
              before <- other.checkpoint(Mentions.id)
              _ <- failing.fail(Mentions.id, Backend.Failure(Position.start, "java.lang.ArithmeticException"))
              _ <- failing.recover(Mentions.id)
              cleared <- failure
              after <- other.checkpoint(Mentions.id)
            yield assertTrue(cleared.isEmpty, before == Some(Position.start), after == before)
      ,
      test("a rebuild folds its rows again from the start, and a lagging catch-up folds none of their events twice"):
        val weights = Weights()
        deployed(database, weights.model): (store, backend) =>
          for
            _ <- store.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              shelfBuilt(ShelfBuilt(back, 4)),
              bookMoved(BookMoved(BookId("1"), front, back))
            )
            head <- backend.head
            // Lags behind after the first event, which it folded at the old weight
            lagging <- backend.catchUp(weights.backend, Position.start, head, maxBatch = 1)
            _ <- ZIO.succeed(weights.weight.set(10))
            _ <- backend.rebuild(weights.backend, NonEmptyList.one(List("front")))
            rebuilt <- backend.get(weights.Weighted.id, List("front"))
            _ <- lagging.traverse(backend.catchUp(weights.backend, _, head, maxBatch = 10))
            atFront <- backend.get(weights.Weighted.id, List("front"))
            atBack <- backend.get(weights.Weighted.id, List("back"))
            checkpoint <- backend.checkpoint(weights.Weighted.id)
          yield assertTrue(
            rebuilt.contains(Json.fromInt(20)),
            atFront.contains(Json.fromInt(20)),
            atBack.contains(Json.fromInt(20)),
            checkpoint.contains(head)
          )
      ,
      test("one node at a time holds the runner lock, and another takes it once its holder releases it or it expires") {
        val (ada, bob) = (UUID(1, 1), UUID(1, 2))
        // Far from the live clock and the test clock alike, so a backend that reads either takes at the wrong time
        val start = Instant.parse("2000-01-01T00:00:00Z")
        def at(seconds: Long) = start.plusSeconds(seconds)
        Resource
          .eval(database)
          .flatMap(_.backend)
          .use: backend =>
            for
              first <- backend.takeRunnerLock(ada, at(0), 1.minute)
              standby <- backend.takeRunnerLock(bob, at(30), 1.minute)
              renewed <- backend.takeRunnerLock(ada, at(30), 1.minute)
              // Past the first lease, but not the renewed one
              outlasted <- backend.takeRunnerLock(bob, at(61), 1.minute)
              _ <- backend.releaseRunnerLock(ada)
              released <- backend.takeRunnerLock(bob, at(61), 1.minute)
              // The lease holds up to its very expiry
              held <- backend.takeRunnerLock(ada, at(121), 1.minute)
              expired <- backend.takeRunnerLock(ada, at(122), 1.minute)
              lost <- backend.takeRunnerLock(bob, at(122), 1.minute)
            yield assertTrue(first, !standby, renewed, !outlasted, released, !held, expired, !lost)
      },
      test("the runner lock's holder is the node that took it, until it releases it or its lease expires") {
        val (ada, bob) = (UUID(1, 1), UUID(1, 2))
        // Far from the live clock and the test clock alike, so a backend that reads either judges the wrong time
        val start = Instant.parse("2000-01-01T00:00:00Z")
        def at(seconds: Long) = start.plusSeconds(seconds)
        Resource
          .eval(database)
          .flatMap(_.backend)
          .use: backend =>
            for
              nobody <- backend.runnerLockHolder(at(0))
              _ <- backend.takeRunnerLock(ada, at(0), 1.minute)
              _ <- backend.takeRunnerLock(bob, at(0), 1.minute)
              taken <- backend.runnerLockHolder(at(0))
              // The lease holds up to its very expiry
              expiring <- backend.runnerLockHolder(at(60))
              expired <- backend.runnerLockHolder(at(61))
              _ <- backend.takeRunnerLock(bob, at(61), 1.minute)
              takenOver <- backend.runnerLockHolder(at(61))
              _ <- backend.releaseRunnerLock(bob)
              released <- backend.runnerLockHolder(at(61))
            yield assertTrue(
              nobody.isEmpty,
              taken.contains(ada),
              expiring.contains(ada),
              expired.isEmpty,
              takenOver.contains(bob),
              released.isEmpty
            )
      },
      test("a follower reads every event its query selects, those appended before it started and after, in order"):
        deployed(database, Deliveries.model): (store, backend) =>
          val moved = query(item("BookMoved")())
          for
            _ <- store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back)), shelfBuilt(ShelfBuilt(front, 4)))
            following <- Runners.follow(backend, moved, Position.start, 10.milliseconds).take(3).compile.toList.fork
            _ <- store.seed(author)(bookMoved(BookMoved(BookId("2"), front, back)))
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(back, 4)), bookMoved(BookMoved(BookId("3"), back, front)))
            followed <- following.join
          yield assertTrue(
            followed.map(_.data.hcursor.get[String]("book").toOption) == List("1", "2", "3").map(Some(_))
          )
      @@ TestAspect.withLiveClock
    )

  extension [E, A](result: Task[Either[E, A]])
    /** The accepted outcome of a command, or a failure naming what it was instead. */
    def accepted: Task[A] = result.flatMap(result => ZIO.fromEither(result.left.map(e => IllegalStateException(s"$e"))))

  /** Settings that poll, renew and back off within milliseconds, so the runners' tests take no longer. */
  val quick: Store.Settings = Store.Settings(
    poll = 10.milliseconds,
    lease = 150.milliseconds,
    backoff = Store.Settings.Backoff(initial = 10.milliseconds, limit = 50.milliseconds),
    timeout = 2.seconds
  )

  def runners(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Deliveries.*

    val move = Move(BookId("1"), front, back)

    suite("Runners")(
      test("the runners catch every async read model up, and a wait ends once it passed a position"):
        Conformance
          .store(database, Deliveries.model, quick)
          .use: store =>
            store.runners.surround:
              for
                _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
                moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                mentioned <- store.await(Mentions, moved.position)
                atFront <- store.get(Mentions, front)
                moves <- store.await(AllMoves, moved.position) *> store.get(AllMoves)
              yield assertTrue(mentioned == Right(()), atFront == 2, moves == 1)
      ,
      test("a wait on a position the read model handles nothing at ends"):
        Conformance
          .store(database, Deliveries.model, quick)
          .use: store =>
            store.runners.surround:
              for
                moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                built <- store.await(Capacities, moved.position)
              yield assertTrue(built == Right(()))
      ,
      test("a wait that no runner ends gives up as a timeout"):
        Conformance
          .store(database, Deliveries.model, quick.copy(timeout = 50.milliseconds))
          .use: store =>
            for
              moved <- store.execute(Inventory.limitedMove)(move, author).accepted
              waited <- store.await(Mentions, moved.position)
              atFront <- store.get(Mentions, front)
            yield assertTrue(waited == Left(Timeout(50.milliseconds)), atFront == 0)
      ,
      test("a failing fold stops its runner alone, which keeps its checkpoint, and resumes once the fold succeeds"):
        val fragility = Fragility()
        import fragility.*
        database.flatMap: factory =>
          (Store[Task](fragility.model, factory, quick), factory.backend(Store.readModels(fragility.model))).tupled.use:
            (store, other) =>
              def failure = other.versions.map(_.find(_.id == Fragile.id).flatMap(_.failure))
              store.runners.surround:
                for
                  _ <- ZIO.succeed(failing.set(true))
                  moved <- store.execute(Inventory.limitedMove)(move, author).accepted
                  mentioned <- store.await(Mentions, moved.position)
                  stopped <- store.await(Fragile, moved.position).timeout(zio.Duration.fromMillis(300))
                  recorded <- failure
                  checkpoint <- other.checkpoint(Fragile.id)
                  _ <- ZIO.succeed(failing.set(false))
                  resumed <- store.await(Fragile, moved.position)
                  cleared <- failure
                  moves <- store.get(Fragile)
                yield assertTrue(
                  mentioned == Right(()),
                  stopped.isEmpty,
                  recorded.map(_.exception) == Some(classOf[IllegalStateException].getName),
                  recorded.map(_.position) == Some(moved.position),
                  checkpoint.exists(_.value < moved.position.value),
                  resumed == Right(()),
                  cleared.isEmpty,
                  moves == 1
                )
      ,
      test("the runner lock passes to a standby node when its holder stops"):
        database.flatMap: factory =>
          val node = Store[Task](Deliveries.model, factory, quick)
          (node, node).tupled.use: (holder, standby) =>
            for
              (_, stop) <- holder.runners.allocated
              _ <- ZIO.sleep(zio.Duration.fromMillis(50))
              position <- standby.runners.surround:
                for
                  first <- holder.execute(Inventory.limitedMove)(move, author).accepted
                  before <- standby.await(AllMoves, first.position)
                  _ <- stop
                  second <- holder.execute(Inventory.limitedMove)(move.copy(from = back, to = front), author).accepted
                  after <- standby.await(AllMoves, second.position)
                yield (before, after)
              moves <- standby.get(AllMoves)
            yield assertTrue(position == (Right(()), Right(())), moves == 2)
    ) @@ TestAspect.withLiveClock

  /** A handler that records every signal it receives, and what it recorded so far, in order. */
  val recording: Task[(Signal => Task[Unit], Task[List[Signal]])] =
    Ref.make(List.empty[Signal]).map(signals => (signal => signals.update(_ :+ signal), signals.get))

  def signals(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*

    val move = Move(BookId("1"), front, back)

    // A lease no renewal misses on a busy machine, so the lock stays with the node that took it
    val steady = quick.copy(lease = 1.minute)

    suite("Signals")(
      test("a command that lost a race reports the conflict, and is decided again"):
        for
          (record, recorded) <- recording
          interleave <- Ref.make[Task[Unit]](ZIO.unit)
          factory <- database
          racing = factory.map(BeforeAppend(_, interleave.getAndSet(ZIO.unit).flatten))
          result <- Store[Task](Inventory.model, racing, signals = record).use: store =>
            // Another move lands after the command read the moves, before it appends
            interleave.set(store.execute(limitedMove)(move, author).unit) *>
              store.execute(limitedMove)(move.copy(book = BookId("2")), author)
          reported <- recorded
        yield assertTrue(
          result.isRight,
          reported.collect { case signal: Signal.Command => signal } == List(Signal.Command.Retried("LimitedMove", 1))
        )
      ,
      test("acquiring reports how far each batch built a new version, then that it is built"):
        val bumped = Versions.TenfoldMentions.id
        for
          (record, recorded) <- recording
          factory <- database
          _ <- Store[Task](Inventory.model, factory).use:
            _.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              bookMoved(BookMoved(BookId("1"), front, back)),
              bookMoved(BookMoved(BookId("2"), back, front))
            )
          positions <- factory.backend.use: backend =>
            backend.head.flatMap(backend.read(Query.All, Position.start, _).map(_.position).compile.toList)
          _ <- Store[Task](Versions.bumped, factory, Store.Settings(batch = 2), record).use_
          reported <- recorded
        yield assertTrue(
          reported == List(
            Signal.Startup.BuildProgress(bumped, positions(1), positions(2)),
            Signal.Startup.BuildProgress(bumped, positions(2), positions(2)),
            Signal.Startup.Built(bumped)
          )
        )
      ,
      test("a failing runner reports that it backs off, and that it resumed once its fold succeeds"):
        val fragility = Fragility()
        import fragility.*
        for
          (record, recorded) <- recording
          factory <- database
          moved <- Store[Task](fragility.model, factory, steady, record).use: store =>
            store.runners.surround:
              for
                _ <- ZIO.succeed(failing.set(true))
                moved <- store.execute(limitedMove)(move, author).accepted
                _ <- until(recorded)(_.exists { case _: Signal.Runner.BackingOff => true; case _ => false })
                _ <- ZIO.succeed(failing.set(false))
                _ <- until(recorded)(_.contains(Signal.Runner.Resumed(RunnerId.ReadModel(Fragile.id))))
              yield moved
          reported <- recorded.map(_.collect { case signal: Signal.Runner => signal })
        yield reported match
          case Signal.Runner
                .LockTaken(_) :: Signal.Runner.BackingOff(readModel, position, exception, retryIn) :: rest =>
            assertTrue(
              readModel == RunnerId.ReadModel(Fragile.id),
              position.contains(moved.position),
              exception == classOf[IllegalStateException].getName,
              retryIn == quick.backoff.initial,
              rest.lastOption.contains(Signal.Runner.Resumed(RunnerId.ReadModel(Fragile.id))),
              rest.count(_ == Signal.Runner.Resumed(RunnerId.ReadModel(Fragile.id))) == 1
            )
          case other => assertNever(s"Unexpected $other")
      ,
      test("status shows every runner's checkpoint, how long its oldest pending event waited, and who runs it"):
        val fragility = Fragility()
        import fragility.*
        for
          (record, recorded) <- recording
          factory <- database
          (idle, failed) <- Store[Task](fragility.model, factory, steady, record).use: store =>
            for
              idle <- store.status
              failed <- store.runners.surround:
                for
                  _ <- ZIO.succeed(failing.set(true))
                  moved <- store.execute(limitedMove)(move, author).accepted
                  _ <- store.await(Deliveries.Mentions, moved.position)
                  _ <- until(recorded)(_.exists { case _: Signal.Runner.BackingOff => true; case _ => false })
                  _ <- ZIO.sleep(zio.Duration.fromMillis(50))
                  status <- store.status
                yield (moved.position, status)
            yield (idle, failed)
          node <- recorded.map(_.collectFirst { case Signal.Runner.LockTaken(node) => node })
        yield
          val (moved, status) = failed
          val (mentions, fragile) = (RunnerId.ReadModel(Deliveries.Mentions.id), RunnerId.ReadModel(Fragile.id))
          val byId = status.runners.map(runner => runner.runner -> runner).toMap
          assertTrue(
            idle == Status(
              Position.start,
              runnerLock = None,
              runners = List(
                Status.Runner(mentions, Position.start, oldestPending = None, Status.State.Running),
                Status.Runner(fragile, Position.start, oldestPending = None, Status.State.Running),
                Status.Runner(RunnerId.Erasure, Position.start, oldestPending = None, Status.State.Running)
              )
            ),
            status.head == moved,
            node.isDefined,
            status.runnerLock == node,
            status.runners.map(_.runner) == List(mentions, fragile, RunnerId.Erasure),
            byId(mentions) == Status.Runner(mentions, moved, oldestPending = None, Status.State.Running),
            byId(fragile).checkpoint == Position.start,
            byId(fragile).oldestPending.exists(_ >= 50.milliseconds),
            byId(fragile).state == Status.State.BackingOff(moved, classOf[IllegalStateException].getName),
            byId(RunnerId.Erasure).state == Status.State.Running
          )
      ,
      test("a runner that can't reach the store reports that it backs off, and runs again once it resumed"):
        val down = AtomicReference(Set.empty[Outage.Read])
        val failed = classOf[IllegalStateException].getName
        for
          (record, recorded) <- recording
          factory <- database
          status <- Store[Task](Deliveries.model, factory.map(Outage(_, down)), steady, record).use: store =>
            store.runners.surround:
              for
                _ <- until(recorded)(_.exists { case _: Signal.Runner.LockTaken => true; case _ => false })
                // Not even its checkpoint, so it can't tell where it failed
                _ <- ZIO.succeed(down.set(Set(Outage.Read.Head, Outage.Read.Checkpoint)))
                _ <- until(recorded)(_.exists:
                  case Signal.Runner.BackingOff(_, None, `failed`, _) => true
                  case _                                              => false)
                // Its checkpoint, where it records the failure
                _ <- ZIO.succeed(down.set(Set(Outage.Read.Head)))
                _ <- until(recorded)(_.exists:
                  case Signal.Runner.BackingOff(_, Some(Position.start), `failed`, _) => true
                  case _                                                              => false)
                _ <- ZIO.succeed(down.set(Set.empty))
                // Each runner that backed off, as one busy with a step all along never did
                _ <- until(recorded): signals =>
                  signals
                    .collect { case Signal.Runner.BackingOff(readModel, _, _, _) => readModel }
                    .forall(readModel => signals.contains(Signal.Runner.Resumed(readModel)))
                status <- store.status
              yield status
        yield assertTrue(status.runners.nonEmpty, status.runners.forall(_.state == Status.State.Running))
      ,
      test("a node that lost the runner lock to another reports it"):
        val thief = UUID(2, 1)
        for
          (record, recorded) <- recording
          factory <- database
          status <- (Store[Task](Deliveries.model, factory, quick, record), factory.backend).tupled.use:
            (store, other) =>
              store.runners.surround:
                for
                  _ <- until(recorded)(_.exists { case _: Signal.Runner.LockTaken => true; case _ => false })
                  node <- recorded.map(_.collectFirst { case Signal.Runner.LockTaken(node) => node })
                  // Between two of its holder's renewals
                  _ <- node.traverse_(node =>
                    (other.releaseRunnerLock(node) *> Clock.instant.flatMap(other.takeRunnerLock(thief, _, 1.minute)))
                      .repeatUntil(identity)
                  )
                  _ <- until(recorded)(signals => node.exists(node => signals.contains(Signal.Runner.LockLost(node))))
                  status <- store.status
                yield status
        yield assertTrue(status.runnerLock.contains(thief))
    ) @@ TestAspect.withLiveClock

  /** Waits until what `recorded` holds satisfies `predicate`, looking every few milliseconds, but no longer than half a
    * minute.
    */
  def until(recorded: Task[List[Signal]])(predicate: List[Signal] => Boolean): Task[Unit] =
    def looking: Task[Unit] = recorded.flatMap: signals =>
      if predicate(signals) then ZIO.unit else ZIO.sleep(zio.Duration.fromMillis(5)) *> looking
    looking.timeoutFail(IllegalStateException("The signals never came"))(zio.Duration.fromSeconds(30))

/** Async read models over the fixture library: how many events concern each shelf, and how many moves there were. */
object Deliveries:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")

  val Mentions = readModel(Inventory.Mentions, int, version = 1, Async)
  val AllMoves = readModel(Inventory.Moves, int, version = 1, Async)

  /** The capacity each shelf was built with, which no move changes. */
  val Capacity = projection("Capacity", by = Shelf)(0).on(shelfBuilt)((_, event) => event.data.capacity)

  val Capacities = readModel(Capacity, int, version = 1, Async)

  val model = EventModel("Deliveries")(
    events,
    constraints = EmptyTuple,
    commands = Inventory.limitedMove,
    readModels = (Mentions, AllMoves, Capacities)
  )

  /** Mentions as a backend keeps it. */
  val mentions: Backend.ReadModel = Store.readModels(model).find(_.id == Mentions.id).get

/** An async read model that weighs every event concerning a shelf by a weight the test changes, as an erasure changes
  * what a fold reads, so a rebuild tells apart rows folded before the change from rows folded after it. Each test makes
  * its own, so tests running at once never see each other's weight.
  */
final class Weights:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val weight: AtomicInteger = AtomicInteger(1)

  val Weighing = projection("Weighted", by = Shelf)(0)
    .on(shelfBuilt)((total, _) => total + weight.get)
    .on(bookMoved)((total, _) => total + weight.get)

  val Weighted = readModel(Weighing, int, version = 1, Async)

  val model =
    EventModel("Weights")(events, constraints = EmptyTuple, commands = Inventory.limitedMove, readModels = Weighted)

  val backend: Backend.ReadModel = Store.readModels(model).head

/** Read models whose parts read one path into two different columns, which a store refuses. */
object Kinds:
  import Agreement.{*, given}

  /** A point read for equality and for nearness. */
  val pointAndValue = EventModel("Agreement")(
    Events(labelled),
    constraints = EmptyTuple,
    commands = label,
    readModels = readModel(Labelling, labels, version = 1, Inline)
      .lookup("at")(s => Equal(s.place, Point.schema))
      .list
      .lookup("nearby")(s => Near(s.place))
      .list
  )

  /** A span read once forwards and once backwards. */
  val swapped = EventModel("Agreement")(
    Events(labelled),
    constraints = EmptyTuple,
    commands = label,
    readModels = readModel(Labelling, labels, version = 1, Inline)
      .lookup("during")(s => Overlaps(s.slot)(_.from, _.until))
      .list
      .lookup("backwards")(s => Overlaps(s.slot)(_.until, _.from))
      .list
  )

/** An inline read model of the fixture library's members, with lookups over where they last brought a book back. */
object Visitors:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val attic: ShelfId = ShelfId("attic")
  val ada: MemberId = MemberId("ada")
  val bob: MemberId = MemberId("bob")
  val cleo: MemberId = MemberId("cleo")
  val dora: MemberId = MemberId("dora")
  val eve: MemberId = MemberId("eve")

  val Visited = readModel(Visiting, visits, version = 1, Inline)
    .lookup("lastAt")(s => Equal(s.last.present.shelf, shelfId))
    .list
    .lookup("byLoans")(s => Equal(s.loans, int))
    .list
    .lookup("onlyAt")(s => (Equal(s.last.present.shelf, shelfId), Equal(s.loans, int)))
    .single
    .lookup("loansWithin")(s => Range(s.loans, int))
    .list
    .lookup("mostLoans")(s => Descending(s.loans, int))
    .paged
    .lookup("byShelf")(s => Ascending(s.last.present.shelf, shelfId))
    .list
    .lookup("byShelfDescending")(s => Descending(s.last.present.shelf, shelfId))
    .list

  /** Every member who ever donated a book to a shelf. */
  final case class Donors(members: Set[MemberId])

  val donors: io.taig.otter.Json.Record[Donors] = field("members", memberIds).toRecord.to[Donors]

  val Donating = projection("Donors", by = Shelf)(Donors(Set.empty))
    .on(donated)((donors, event) => Donors(donors.members ++ event.data.donors))

  val Donations = readModel(Donating, donors, version = 1, Inline)
    .lookup("donatedBy")(s => Contains(s.members, memberId))
    .list

  /** How many books were ever borrowed, from any shelf. */
  val Tallying =
    projection("Tally", global)(Visits(0, None)).on(borrowed)((tally, _) => tally.copy(loans = tally.loans + 1))

  val Tally = readModel(Tallying, visits, version = 1, Inline)
    .lookup("lent")(s => Range(s.loans, int))
    .paged

  /** `members` donate a book to `shelf` together. */
  def give(shelf: ShelfId, members: MemberId*) =
    donated(Donated(BookId("1"), shelf, members.toSet, rare = false))

  /** `member` borrows a book, which leaves where they last brought one back as it was. */
  def lend(member: MemberId) = borrowed(Borrowed(member, BookId("1"), Location(front)))

  /** `member` borrows a book and brings it back to `shelf`. */
  def visit(member: MemberId, shelf: ShelfId) = returned(Returned(BookId("1"), shelf, Some(member)))

  val model =
    EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (Visited, Donations, Tally)
    )

  /** Read models a store refuses: a filtered path named like the key, a lookup with a long name, a lookup of the whole
    * state, a view named like another read model's table, two lookups named alike in snake case, a view with a long
    * name, and two filters that read one path through different schemas. Besides them, read models named after Grimm's
    * own tables, which a store doesn't refuse.
    */
  object Unnameable:
    val Places = projection("Places", by = Shelf)(Location(ShelfId("")))
      .on(shelfBuilt)((_, event) => Location(event.data.shelf))

    val shared = EventModel("Places")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Places, location, version = 1, Inline).lookup("byShelf")(s => Equal(s.shelf, shelfId)).list
    )

    val long = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Visiting, visits, version = 1, Inline)
        .lookup("byLoansbyLoansbyLoansbyLoansbyLoansbyLoans")(s => Equal(s.loans, int))
        .list
    )

    /** A lookup of the whole state, whose column has no name. */
    val root = EventModel("Loans")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Loans, int, version = 1, Inline).lookup("having")(s => Equal(s, int)).list
    )

    /** Loans, under a name whose first version's table is `view_visiting_v1`. */
    val ViewVisiting = projection("ViewVisiting", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Loans, under a name whose view is `view_visiting_v1`. */
    val VisitingV1 = projection("VisitingV1", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Two read models, the view of the second being the table of the first's first version. */
    val colliding = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (readModel(ViewVisiting, int, version = 1, Inline), readModel(VisitingV1, int, version = 1, Inline))
    )

    /** The visitors with two lookups whose names differ, but not once they are snake case, so their indexes would share
      * a name.
      */
    val snaked = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Visiting, visits, version = 1, Inline)
        .lookup("byShelf")(s => Equal(s.last.present.shelf, shelfId))
        .list
        .lookup("by_shelf")(s => Equal(s.loans, int))
        .list
    )

    /** Loans, under the name of Grimm's own table of events. */
    val Event = projection("Event", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Loans, under the name Grimm's table of events once had. */
    val GrimmEvent = projection("GrimmEvent", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** The loans under the name of Grimm's own table of events. */
    val EventLoans = readModel(Event, int, version = 1, Inline)

    /** Read models named after Grimm's own tables. */
    val internal = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (EventLoans, readModel(GrimmEvent, int, version = 1, Inline))
    )

    /** Loans, under a name that fits in 63 bytes, but not once it is the name of its view. */
    val Tall = projection("VisitingVisitingVisitingVisitingVisitingVisitingVisiting", by = Member)(0).on(borrowed)(
      (loans, _) => loans + 1
    )

    /** A read model whose view has a name over 63 bytes. */
    val tall = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Tall, int, version = 1, Inline)
    )

    /** A location written under another key than `location` writes it. */
    val place: io.taig.otter.Json.Record[Location] = field("place", shelfId).toRecord.to[Location]

    val conflicting = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Visiting, visits, version = 1, Inline)
        .lookup("lastAt")(s => Equal(s.last, location))
        .list
        .lookup("lastPlace")(s => Equal(s.last, place))
        .list
    )

  /** The visitors ordered by where they last brought a book back, which is a record. */
  val unorderable = EventModel("Visitors")(
    events,
    constraints = EmptyTuple,
    commands = giveBack,
    readModels =
      readModel(Visiting, visits, version = 1, Inline).lookup("byPlace")(s => Ascending(s.last, location)).list
  )

  /** The model with the visitors' lookups changed, at the same version. */
  val relooked = EventModel("Visitors")(
    events,
    constraints = EmptyTuple,
    commands = giveBack,
    readModels = readModel(Visiting, visits, version = 1, Inline).lookup("byLoans")(s => Equal(s.loans, int)).list
  )

/** Inline read models over the fixture library: one kept by shelf, one global, and one whose fold fails on a shelf
  * built without capacity.
  */
object Inventory:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val attic: ShelfId = ShelfId("attic")

  /** How many events concern each shelf: a move concerns both of its shelves. */
  val Mentions = projection("Mentions", by = Shelf)(0)
    .on(shelfBuilt)((count, _) => count + 1)
    .on(bookMoved)((count, _) => count + 1)

  /** How many moves there were, anywhere. */
  val Moves = projection("Moves", global)(0).on(bookMoved)((count, _) => count + 1)

  /** A hundred places spread over a shelf's capacity, which divides by zero for a shelf without one. */
  val Density = projection("Density", by = Shelf)(0).on(shelfBuilt)((_, event) => 100 / event.data.capacity)

  val ShelfMentions = readModel(Mentions, int, version = 1, Inline)
  val AllMoves = readModel(Moves, int, version = 1, Inline)
  val ShelfDensity = readModel(Density, int, version = 2, Inline)

  val TooManyMoves = rejection("TooManyMoves")

  /** Moves a book, but only two books in all. */
  val limitedMove = command(
    "LimitedMove",
    input = (field("book", bookId) :* field("from", shelfId) :* field("to", shelfId)).to[Move]
  )
    .reads(_ => (moves = Moves))
    .emits(bookMoved)
    .rejects(TooManyMoves)
    .decide: (input, state, _, _) =>
      if state.moves >= 2 then Left(TooManyMoves)
      else Right(Accept(List(bookMoved(BookMoved(input.book, input.from, input.to))), ()))

  val model = EventModel("Inventory")(
    events,
    constraints = EmptyTuple,
    commands = limitedMove,
    readModels = (ShelfMentions, AllMoves, ShelfDensity)
  )

  /** The inventory as later deploys declare it: with mentions at another version, changed without a bump, or gone. */
  object Versions:
    /** Ten for every event that concerns a shelf, so a version built from the start differs from version 1 at every
      * shelf.
      */
    val Tenfold = projection("Mentions", by = Shelf)(0)
      .on(shelfBuilt)((count, _) => count + 10)
      .on(bookMoved)((count, _) => count + 10)

    val TenfoldMentions = readModel(Tenfold, int, version = 2, Inline)

    /** Mentions counted from one: a changed initial state, at the same version. */
    val FromOne = projection("Mentions", by = Shelf)(1)
      .on(shelfBuilt)((count, _) => count + 1)
      .on(bookMoved)((count, _) => count + 1)

    val bumped = EventModel("Inventory")(
      events,
      constraints = EmptyTuple,
      commands = limitedMove,
      readModels = (TenfoldMentions, AllMoves, ShelfDensity)
    )

    val unbumped = EventModel("Inventory")(
      events,
      constraints = EmptyTuple,
      commands = limitedMove,
      readModels = (readModel(FromOne, int, version = 1, Inline), AllMoves, ShelfDensity)
    )

    val undeclared =
      EventModel("Inventory")(
        events,
        constraints = EmptyTuple,
        commands = limitedMove,
        readModels = (AllMoves, ShelfDensity)
      )

/** Mentions beside an async read model of the moves whose fold fails while the test says so. Each test makes its own,
  * so tests running at once never see each other's failures.
  */
final class Fragility:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val failing: AtomicBoolean = AtomicBoolean(false)

  // A handler that fails is what this read model is for
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Breaking = projection("Fragile", global)(0).on(bookMoved): (moves, _) =>
    if failing.get then throw new IllegalStateException("Failing on purpose") else moves + 1

  val Fragile = readModel(Breaking, int, version = 1, Async)

  val model = EventModel("Fragility")(
    events,
    constraints = EmptyTuple,
    commands = Inventory.limitedMove,
    readModels = (Deliveries.Mentions, Fragile)
  )
