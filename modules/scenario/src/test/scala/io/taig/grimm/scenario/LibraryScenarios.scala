package io.taig.grimm.scenario

import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.*

import java.time.Instant

/** The fixture library as an event model, with scenarios that every runner has to pass. */
object LibraryScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val librarian: Author = Author(member = Some(MemberId("librarian")))
  val supplied = (now = Instant.EPOCH, loan = loanId)

  val library = EventModel("Library")(events, commands = (borrow, move, peek))

  val all: List[Scenario] = List(
    scenario(borrow, "A member borrows from a shelf with room")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
      .when(Borrow(alice, BookId("1"), front), librarian, supplied)
      .thenAccepted(List(borrowed(Borrowed(alice, BookId("1"), Location(front)))), loanId),
    scenario(borrow, "A full shelf lends nothing")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)), borrowed(Borrowed(bob, BookId("2"), Location(front))))
      .when(Borrow(alice, BookId("1"), front), librarian, supplied)
      .thenRejected(ShelfFull),
    scenario(borrow, "A member with two loans can't borrow a third")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 9)),
        shelfBuilt(ShelfBuilt(back, capacity = 9)),
        borrowed(Borrowed(alice, BookId("1"), Location(back))),
        borrowed(Borrowed(alice, BookId("2"), Location(front)))
      )
      .when(Borrow(alice, BookId("3"), front), librarian, supplied)
      .thenRejected(TooManyLoans(2)),
    scenario(borrow, "Another shelf's loans don't fill this one")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        shelfBuilt(ShelfBuilt(back, capacity = 1)),
        borrowed(Borrowed(bob, BookId("2"), Location(back)))
      )
      .when(Borrow(alice, BookId("1"), front), librarian, supplied)
      .thenAccepted(List(borrowed(Borrowed(alice, BookId("1"), Location(front)))), loanId),
    scenario(move, "A move emits one event tagged with both shelves")
      .givenEvents(bookMoved(BookMoved(BookId("1"), back, front)))
      .when(Move(BookId("1"), front, back), librarian)
      .thenAccepted(List(bookMoved(BookMoved(BookId("1"), front, back)))),
    scenario(peek, "A command that emits nothing is accepted with its reply")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
      .when(Borrow(alice, BookId("1"), front), librarian)
      .thenAccepted(Nil)
  )
