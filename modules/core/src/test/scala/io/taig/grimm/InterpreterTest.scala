package io.taig.grimm

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import io.taig.grimm.Fixture.*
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
    Interpreter.decide(Fixture.borrow)(Borrow(member, BookId("b"), shelf), supplied, author, stored(history.toList))

  override def spec: Spec[TestEnvironment, Any] = suite("InterpreterTest")(
    test("the query is the OR of the model's query items, each with the tag value bound from the input"):
      val query = Interpreter.query(Fixture.borrow)(Borrow(alice, BookId("b"), front))
      assertTrue(
        query == Some(
          Query.Items(
            NonEmptyList.of(
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed"), Set(Tag("Shelf", "front"))),
              QueryItem(NonEmptySet.of("Borrowed"), Set(Tag("Member", "alice")))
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
              QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed"), Set(Tag("Shelf", "front"))),
              QueryItem(NonEmptySet.of("Borrowed"), Set(Tag("Member", "alice")))
            )
          )
        ),
        state.shelf == ShelfState(capacity = 2, taken = 1),
        state.loans == 1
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
  )
