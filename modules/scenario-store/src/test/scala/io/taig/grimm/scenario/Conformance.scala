package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Resource
import io.circe.Json
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Inline
import io.taig.grimm.Lockers
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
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
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID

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
      interleavings(Resource.eval(database).flatMap(_(Nil))),
      scenarios(database),
      constraints(database),
      readModels(database),
      versions(database)
    )

  /** A store of `model` over a fresh database from `database`. */
  def store[X <: EventModel[?, ?, ?, ?, ?, ?] & Singleton](
      database: Database,
      model: X
  ): Resource[Task, Store[Task, X]] =
    Resource.eval(database).flatMap(Store[Task](model, _))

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
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), head == Position.start)
    )

  def scenarios(database: Database): Spec[Any, Throwable] =
    import LibraryScenarios.library
    val runner = StoreRunner(library, store(database, library))
    suite("The fixture library on a store")(
      LibraryScenarios.commands.map(scenario =>
        test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
      )*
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
          moved <- store.execute(limitedMove)(Move(BookId("1"), front, back), author)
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
          first <- store.execute(limitedMove)(moving, author)
          second <- store.execute(limitedMove)(moving.copy(from = back, to = front), author)
          third <- store.execute(limitedMove)(moving, author)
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
          first <- store.execute(limitedMove)(moving, author)
          second <- store.execute(limitedMove)(moving, author)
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

  def versions(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*
    import Inventory.Versions.*

    /** The versions of the read model `name` stored in the database `factory` opens, and whether each is current. */
    def stored(factory: Backend.Factory[Task], name: String): Task[List[(ReadModel.Id, Boolean)]] =
      factory(Nil).use(_.versions).map(_.filter(_.id.name == name).map(version => version.id -> version.current))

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
