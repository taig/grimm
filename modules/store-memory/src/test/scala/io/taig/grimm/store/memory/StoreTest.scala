package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import cats.effect.Resource
import io.circe.Json
import io.taig.grimm.Accept
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Lookup
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag
import io.taig.grimm.command
import io.taig.grimm.fresh
import io.taig.grimm.projection
import io.taig.grimm.scenario.BeforeAppend
import io.taig.grimm.scenario.Deliveries
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.Returns
import io.taig.grimm.scenario.Visitors
import io.taig.grimm.store.Accepted
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import io.taig.otter.component.JsonComponent.uuid
import zio.Exit
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

import java.time.Instant
import java.util.UUID
import scala.compiletime.testing.typeCheckErrors

object StoreTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val author: Author = Author(member = None)

  /** Records every loan id it is supplied, and borrows like `borrow`. */
  val supplied: scala.collection.mutable.ListBuffer[UUID] = scala.collection.mutable.ListBuffer.empty

  val recording = command[Borrow]("Recording")
    .reads(input => (shelf = Shelves.of(input.shelf)))
    .emits(borrowed)
    .rejects(ShelfFull)
    .supplies((loan = fresh(uuid)))
    .decide: (input, state, values, _) =>
      supplied += values.loan
      if state.shelf.taken >= state.shelf.capacity then Left(ShelfFull)
      else Right(Accept(List(borrowed(Borrowed(input.member, input.book, Location(input.shelf)))), values.loan))

  /** Records every envelope it folds and the metadata `decide` receives. */
  val seen: scala.collection.mutable.ListBuffer[Event[Any, Author] | Author] = scala.collection.mutable.ListBuffer.empty

  val Seen = projection("Seen", by = Shelf)(0).on(shelfBuilt): (count, event) =>
    seen += event
    count + 1

  val inspect = command[Borrow]("Inspect")
    .reads(input => (seen = Seen.of(input.shelf)))
    .decide: (_, _, _, metadata) =>
      seen += metadata
      Right(Accept(Nil, ()))

  val library = EventModel("Library")(events, commands = (borrow, peek, recording, inspect))

  /** A backend that runs what `interleave` holds, once, right before the next append: another writer's append that
    * lands between a command's read and its own append, or right before its last attempt reads.
    */
  def interleaved(interleave: Ref[Task[Unit]]): Backend.Factory[Task] =
    Backend.Factory(
      Resource.eval(MemoryKeyStore.empty[Task]),
      readModels =>
        Resource
          .eval(MemoryDatabase.empty[Task])
          .map(database => BeforeAppend(MemoryBackend(readModels, database), interleave.getAndSet(ZIO.unit).flatten))
    )

  def seeded(store: Store[Task, library.type], capacity: Int): Task[Unit] =
    store.seed(author)(shelfBuilt(ShelfBuilt(front, capacity)))

  def borrowing(member: MemberId, book: String): Borrow = Borrow(member, BookId(book), front)

  override val spec: Spec[TestEnvironment, Any] = suite("StoreTest")(
    test("an accepted command appends its events, stamped with UUIDv7 ids and the clock's time, and replies"):
      Store
        .memory[Task](library)
        .use: store =>
          for
            _ <- TestClock.setTime(Instant.parse("2026-11-28T12:00:00Z"))
            _ <- seeded(store, capacity = 1)
            result <- store.execute(borrow)(borrowing(alice, "1"), author)
          yield result match
            case Right(Accepted(loan, List(event), position)) =>
              assertTrue(
                event.eventType == "Borrowed",
                event.data == Borrowed(alice, BookId("1"), Location(front)),
                event.tags.map(_.show) == List("Member:alice", "Shelf:front"),
                event.metadata == author,
                event.id.version == 7,
                event.recorded == Instant.parse("2026-11-28T12:00:00Z"),
                event.position == position,
                position.value > Position.start.value,
                loan.version == 7
              )
            case other => assertNever(s"Unexpected $other")
    ,
    test("a command that emits nothing appends nothing and is accepted at the head it read"):
      Store
        .memory[Task](library)
        .use: store =>
          for
            _ <- seeded(store, capacity = 1)
            first <- store.execute(peek)(borrowing(alice, "1"), author)
            second <- store.execute(peek)(borrowing(alice, "1"), author)
          yield assertTrue(
            first.map(_.events) == Right(Nil),
            first.map(_.position) == second.map(_.position),
            first.exists(_.position.value > Position.start.value)
          )
    ,
    test("a rejection is returned as a value, and nothing is appended"):
      Store
        .memory[Task](library)
        .use: store =>
          for
            _ <- seeded(store, capacity = 1)
            _ <- store.execute(borrow)(borrowing(bob, "2"), author)
            rejected <- store.execute(borrow)(borrowing(alice, "1"), author)
            peeked <- store.execute(peek)(borrowing(alice, "1"), author)
            accepted <- store.execute(peek)(borrowing(alice, "1"), author)
          yield assertTrue(rejected == Left(ShelfFull), peeked.map(_.position) == accepted.map(_.position))
    ,
    test("a lost race is decided again on the new state, with the same supplied values"):
      for
        interleave <- Ref.make[Task[Unit]](ZIO.unit)
        result <- Store[Task](library, interleaved(interleave)).use: store =>
          for
            _ <- seeded(store, capacity = 1)
            _ <- ZIO.succeed(supplied.clear())
            // Bob takes the last place after alice's command read the shelf, before it appends
            _ <- interleave.set(store.execute(borrow)(borrowing(bob, "2"), author).unit)
            result <- store.execute(recording)(borrowing(alice, "1"), author)
          yield result
        loans = supplied.toList
      yield assertTrue(result == Left(ShelfFull), loans.size == 2, loans.distinct.size == 1)
    ,
    test("without retries, a command is decided once, on what another appended before it took the lock"):
      for
        interleave <- Ref.make[Task[Unit]](ZIO.unit)
        result <- Store[Task](library, interleaved(interleave), Store.Settings(retries = 0)).use: store =>
          seeded(store, capacity = 1) *>
            interleave.set(store.execute(borrow)(borrowing(bob, "2"), author).unit) *>
            store.execute(borrow)(borrowing(alice, "1"), author)
      yield assertTrue(result == Left(ShelfFull))
    ,
    test("a race lost once with retries left is accepted on the retry"):
      for
        interleave <- Ref.make[Task[Unit]](ZIO.unit)
        result <- Store[Task](library, interleaved(interleave)).use: store =>
          seeded(store, capacity = 2) *>
            interleave.set(store.execute(borrow)(borrowing(bob, "2"), author).unit) *>
            store.execute(borrow)(borrowing(alice, "1"), author)
      yield assertTrue(result.isRight)
    ,
    test("envelopes carry the tags and metadata stored with an event, not tags derived again from its data"):
      val librarian = Author(member = Some(MemberId("librarian")))
      // Stored with a bare tag that the declaration of `ShelfBuilt` doesn't derive (any longer)
      val stored = NewEvent(
        id = UUID(0, 1),
        eventType = "ShelfBuilt",
        version = shelfBuilt.version,
        tags = List(Tag("Shelf", "front"), Tag("Legacy", None)),
        data = Json.obj("shelf" -> Json.fromString("front"), "capacity" -> Json.fromInt(1)),
        metadata = Json.obj("member" -> Json.fromString("librarian")),
        recorded = Instant.EPOCH
      )
      for
        database <- MemoryDatabase.empty[Task]
        _ <- database.factory.backend.use(_.appending(_.insert(NonEmptyList.of(stored), condition = None)))
        _ <- ZIO.succeed(seen.clear())
        result <- Store[Task](library, database.factory)
          .use(_.execute(inspect)(borrowing(alice, "1"), author))
      yield seen.toList match
        case List(event: Event[?, ?], metadata) =>
          assertTrue(
            result.isRight,
            event.tags == List(Tag("Shelf", "front"), Tag("Legacy", None)),
            event.metadata == librarian,
            event.data == ShelfBuilt(front, capacity = 1),
            metadata == author
          )
        case other => assertNever(s"Unexpected $other")
    ,
    test("acquiring a store refuses an invalid event model"):
      // Reads `Stock`, which consumes `BookMoved`, an event type the event set doesn't contain
      val count = command[Borrow]("Count")
        .reads(input => (stock = Stock.of(input.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val invalid = EventModel("Library")(Events(shelfBuilt, borrowed), commands = count)
      for exit <- Store.memory[Task](invalid).use(_ => ZIO.unit).exit
      yield assertTrue(
        exit == Exit.fail(
          Defect.InvalidModel(NonEmptyList.of(EventModel.Violation.UnknownEventType("projection:Stock", "BookMoved")))
        )
      )
    ,
    test("execute compiles only for a command of the store's event model"):
      val other = EventModel("Other")(events, commands = move)
      val refused = typeCheckErrors(
        "(store: Store[Task, other.type]) => store.execute(borrow)(borrowing(alice, \"1\"), author)"
      )
      val allowed = typeCheckErrors(
        "(store: Store[Task, other.type]) => store.execute(move)(Move(BookId(\"1\"), front, front), author)"
      )
      assertTrue(refused.exists(_.message.contains("isn't a command of the event model")), allowed.isEmpty)
    ,
    test("count compiles only for a lookup of a read model of the store's event model"):
      val foreign = typeCheckErrors(
        "(store: Store[Task, Inventory.model.type]) => store.count(Visitors.Visited.byLoans)(1)"
      )
      val allowed = typeCheckErrors(
        "(store: Store[Task, Visitors.model.type]) => store.count(Visitors.Visited.byLoans)(1)"
      )
      assertTrue(foreign.exists(_.message.contains("has no read model named")), allowed.isEmpty)
    ,
    test("a lookup of a read model's object compiles only in a store of its event model, with its arguments"):
      val foreign = typeCheckErrors(
        "(store: Store[Task, Inventory.model.type]) => store.lookup(Returns.ShelfReturners.broughtBy)(alice)"
      )
      val otherArgument = typeCheckErrors(
        "(store: Store[Task, Returns.eight.type]) => store.lookup(Returns.ShelfReturners.broughtBy)(front)"
      )
      val allowed = typeCheckErrors(
        """(store: Store[Task, Returns.eight.type]) =>
             val rows: Task[List[Lookup.Row[ShelfId, Visitors.Donors]]] =
               store.lookup(Returns.ShelfReturners.broughtBy)(alice)"""
      )
      assertTrue(
        foreign.exists(_.message.contains("has no read model named")),
        otherArgument.exists(_.message.contains("Required: io.taig.grimm.Fixture.MemberId")),
        allowed.isEmpty
      )
    ,
    test("a read model's object is fetched only from a store of its event model"):
      val foreign = typeCheckErrors(
        "(store: Store[Task, Inventory.model.type]) => store.get(Returns.ShelfReturners, front)"
      )
      val allowed = typeCheckErrors(
        "(store: Store[Task, Returns.eight.type]) => store.get(Returns.ShelfReturners, front)"
      )
      assertTrue(foreign.exists(_.message.contains("isn't a read model of the event model")), allowed.isEmpty)
    ,
    test("await compiles only for an async read model of the store's event model"):
      val inline = typeCheckErrors(
        "(store: Store[Task, Inventory.model.type]) => store.await(Inventory.ShelfMentions, Position.start)"
      )
      val foreign = typeCheckErrors(
        "(store: Store[Task, Inventory.model.type]) => store.await(Deliveries.Mentions, Position.start)"
      )
      val allowed = typeCheckErrors(
        "(store: Store[Task, Deliveries.model.type]) => store.await(Deliveries.Mentions, Position.start)"
      )
      assertTrue(
        inline.exists(_.message.contains("only async can be awaited")),
        foreign.exists(_.message.contains("isn't a read model of the event model")),
        allowed.isEmpty
      )
    ,
    test("a row is read as a command left it only from an inline read model of the store's event model"):
      val async = typeCheckErrors(
        """(store: Store[Task, Deliveries.model.type], accepted: Accepted[Unit, Author]) =>
             store.get(Deliveries.Mentions, front, after = accepted)"""
      )
      val asyncGlobal = typeCheckErrors(
        """(store: Store[Task, Deliveries.model.type], accepted: Accepted[Unit, Author]) =>
             store.get(Deliveries.AllMoves, after = accepted)"""
      )
      val foreign = typeCheckErrors(
        """(store: Store[Task, Deliveries.model.type], accepted: Accepted[Unit, Author]) =>
             store.get(Inventory.ShelfMentions, front, after = accepted)"""
      )
      val allowed = typeCheckErrors(
        """(store: Store[Task, Inventory.model.type], accepted: Accepted[Unit, Author]) =>
             (store.get(Inventory.ShelfMentions, front, after = accepted), store.get(Inventory.AllMoves, after = accepted))"""
      )
      assertTrue(
        async.exists(_.message.contains("no command leaves a row of it behind")),
        asyncGlobal.exists(_.message.contains("no command leaves a row of it behind")),
        foreign.exists(_.message.contains("isn't a read model of the event model")),
        allowed.isEmpty
      )
  )
