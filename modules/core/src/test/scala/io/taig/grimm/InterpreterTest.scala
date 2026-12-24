package io.taig.grimm

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import io.taig.grimm.Fixture.{*, given}
import zio.test.*

import java.time.Instant
import java.util.UUID

object InterpreterTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")

  val author: Author = Author(member = None)
  val supplied = (now = Instant.EPOCH, loan = loanId)

  /** `emitted` as the store would hand it back: at a position, with an id and a time recorded. */
  def stored(emitted: List[Emitted[String]]): List[Event[Any, Author]] = emitted.zipWithIndex.map: (event, index) =>
    Event(
      id = new UUID(0, index.toLong),
      eventType = event.eventType.name,
      data = event.data,
      tags = event.tags,
      position = Position(index.toLong + 1),
      recorded = Instant.EPOCH,
      metadata = author
    )

  def borrow(member: MemberId, shelf: ShelfId, history: Emitted[String]*) =
    Interpreter.decide(EventModel("Library")(events, commands = Fixture.borrow))(Fixture.borrow)(
      Borrow(member, BookId("b"), shelf),
      supplied,
      author,
      stored(history.toList)
    )

  override def spec: Spec[TestEnvironment, Any] = suite("InterpreterTest")(
    test("the query is the OR of the model's query items, each with the tag value bound from the input"):
      val query = Interpreter.query(Fixture.borrow)(Borrow(alice, BookId("b"), front))
      assertTrue(
        query == Some(
          Query.Items(
            NonEmptyList.of(
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", "front"))),
              QueryItem(NonEmptySet.of("Borrowed", "Returned"), Set(Tag("Member", "alice")))
            )
          )
        )
      )
    ,
    test("each read folds only the events its own query item selects"):
      val state = Interpreter.state(Fixture.borrow)(
        Borrow(alice, BookId("b"), front),
        stored(
          List(
            shelfBuilt(ShelfBuilt(front, capacity = 2)),
            shelfBuilt(ShelfBuilt(back, capacity = 5)),
            // Alice's loan from the back shelf counts for her, but not for the front shelf
            borrowed(Borrowed(alice, BookId("1"), Location(back))),
            // Bob's loan from the front shelf counts for the shelf, but not for Alice
            borrowed(Borrowed(bob, BookId("2"), Location(front))),
            // Tagged with Alice, but not an event type the loans projection consumes
            joined(Joined(alice))
          )
        )
      )
      assertTrue(state.shelf == ShelfState(capacity = 2, taken = 1), state.loans == 1)
    ,
    test("a handler that takes its key folds an event once per value of the kept-by tag type, with that value"):
      val state = Interpreter.state(Fixture.move)(
        Move(BookId("1"), from = front, to = back),
        stored(List(bookMoved(BookMoved(BookId("1"), from = front, to = back))))
      )
      assertTrue(state.from == -1, state.to == 1)
    ,
    test("an inline model is a decision model named after the command, whose reads are bound to the input"):
      val input = Borrow(alice, BookId("b"), front)
      val state = Interpreter.state(Fixture.peek)(
        input,
        stored(
          List(
            shelfBuilt(ShelfBuilt(front, capacity = 2)),
            borrowed(Borrowed(alice, BookId("1"), Location(back))),
            borrowed(Borrowed(bob, BookId("2"), Location(front)))
          )
        )
      )
      assertTrue(
        Fixture.peek.model.map(_.model.name) == Some("Peek"),
        Interpreter.query(Fixture.peek)(input) == Some(
          Query.Items(
            NonEmptyList.of(
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", "front"))),
              QueryItem(NonEmptySet.of("Borrowed", "Returned"), Set(Tag("Member", "alice")))
            )
          )
        ),
        state.shelf == ShelfState(capacity = 2, taken = 1),
        state.loans == 1
      )
    ,
    test("each selector derives its tags by its cardinality, in declaration order, bare tags without a value"):
      val rare = donated(Donated(BookId("1"), front, donors = Set(alice, bob), rare = true))
      val common = donated(Donated(BookId("2"), front, donors = Set.empty, rare = false))
      val byAlice = returned(Returned(BookId("1"), front, member = Some(alice)))
      val dropped = returned(Returned(BookId("1"), front, member = None))
      assertTrue(
        rare.tags == List(
          Tag("Shelf", "front"),
          Tag("Member", "alice"),
          Tag("Member", "bob"),
          Tag("Rare", None),
          Tag("Gift", None)
        ),
        common.tags == List(Tag("Shelf", "front"), Tag("Gift", None)),
        byAlice.tags == List(Tag("Shelf", "front"), Tag("Member", "alice")),
        dropped.tags == List(Tag("Shelf", "front")),
        rare.tags.map(_.show) == List("Shelf:front", "Member:alice", "Member:bob", "Rare", "Gift")
      )
    ,
    test("an optional parameter reads its projection only when bound to a value"):
      val history = stored(
        List(shelfBuilt(ShelfBuilt(front, capacity = 2)), borrowed(Borrowed(alice, BookId("1"), Location(front))))
      )
      val byAlice = Returned(BookId("1"), front, member = Some(alice))
      val dropped = Returned(BookId("1"), front, member = None)
      val shelf = QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", "front")))
      assertTrue(
        Interpreter.state(giveBack)(byAlice, history).loans == Some(1),
        Interpreter.state(giveBack)(dropped, history).loans == None,
        Interpreter.state(giveBack)(dropped, history).shelf == ShelfState(capacity = 2, taken = 1),
        Interpreter.query(giveBack)(byAlice) == Some(
          Query.Items(
            NonEmptyList.of(shelf, QueryItem(NonEmptySet.of("Borrowed", "Returned"), Set(Tag("Member", "alice"))))
          )
        ),
        Interpreter.query(giveBack)(dropped) == Some(Query.Items(NonEmptyList.of(shelf)))
      )
    ,
    test("an each parameter reads its projection once per value, each from its own query item, keyed by the value"):
      val input = Donated(BookId("9"), front, donors = Set(alice, bob), rare = false)
      val state = Interpreter.state(donate)(
        input,
        stored(
          List(
            borrowed(Borrowed(alice, BookId("1"), Location(front))),
            borrowed(Borrowed(alice, BookId("2"), Location(back))),
            returned(Returned(BookId("2"), back, member = Some(alice)))
          )
        )
      )
      val loans = NonEmptySet.of("Borrowed", "Returned")
      assertTrue(
        state.loans == Map(alice -> 1, bob -> 0),
        Interpreter.query(donate)(input).collect { case Query.Items(items) => items.toList.drop(1) } == Some(
          List(QueryItem(loans, Set(Tag("Member", "alice"))), QueryItem(loans, Set(Tag("Member", "bob"))))
        ),
        Interpreter.state(donate)(input.copy(donors = Set.empty), Nil).loans == Map.empty
      )
    ,
    test("a nested model's state is under its entry name, and a model read twice folds each read for its own bindings"):
      val input = Exchange(alice, back = BookId("1"), take = BookId("2"), from = front, to = back)
      val state = Interpreter.state(exchange)(
        input,
        stored(
          List(
            shelfBuilt(ShelfBuilt(front, capacity = 3)),
            shelfBuilt(ShelfBuilt(back, capacity = 1)),
            borrowed(Borrowed(alice, BookId("1"), Location(front))),
            borrowed(Borrowed(bob, BookId("3"), Location(back)))
          )
        )
      )
      assertTrue(
        state.from == (shelf = ShelfState(capacity = 3, taken = 1), loans = 1),
        state.to == (shelf = ShelfState(capacity = 1, taken = 1), loans = 1),
        // Lending's item for the member is read twice, and appears once
        Interpreter.query(exchange)(input) == Some(
          Query.Items(
            NonEmptyList.of(
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", "front"))),
              QueryItem(NonEmptySet.of("Borrowed", "Returned"), Set(Tag("Member", "alice"))),
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", "back")))
            )
          )
        )
      )
    ,
    test("decide accepts with the events and the reply it returns"):
      val result = borrow(alice, front, shelfBuilt(ShelfBuilt(front, capacity = 1)))
      assertTrue(
        result.map(_.reply) == Right(loanId),
        result.map(_.events.map(event => (event.eventType.name, event.data, event.tags))) == Right(
          List(
            (
              "Borrowed",
              Borrowed(alice, BookId("b"), Location(front)),
              List(Tag("Member", "alice"), Tag("Shelf", "front"))
            )
          )
        )
      )
    ,
    test("decide rejects against the folded state"):
      val full = borrow(
        alice,
        front,
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        borrowed(Borrowed(bob, BookId("1"), Location(front)))
      )
      val busy = borrow(
        alice,
        front,
        shelfBuilt(ShelfBuilt(front, capacity = 9)),
        borrowed(Borrowed(alice, BookId("1"), Location(back))),
        borrowed(Borrowed(alice, BookId("2"), Location(back)))
      )
      assertTrue(full == Left(ShelfFull), busy == Left(TooManyLoans(2)))
    ,
    test("a decision returns events of the event set's own event types, not of others that share their names"):
      import Lockers.*
      // Lists the event type of the event set, which is all that the event model and the compiler see
      def taking(eventType: EventType["LockerTaken", LockerTaken, ?]) =
        val take = command("Take", input = Lockers.taking)
          .emits(lockerTaken)
          .decide: (input, _, _, _) =>
            val taken = LockerTaken(input.locker, input.member)
            Right(Accept(List(lockerTaken(taken), eventType(taken)), ()))
        val model = EventModel("Lockers")(Lockers.events, constraints = Occupancy, commands = take)
        val decided = scala.util.Try:
          Interpreter.decide(model)(take)(Take(LockerId("blue"), alice), NamedTuple.Empty, Author(None), Nil)
        (model.validate, decided.toEither.map(_.map(_.events.size)))
      // Carries no tags, so nobody would find the locker taken
      val untagged = event("LockerTaken")(lockerTaken.schema)
      assertTrue(
        taking(lockerTaken) == (Nil, Right(Right(2))),
        taking(untagged) == (Nil, Left(ForeignEvent("LockerTaken")))
      )
  )
