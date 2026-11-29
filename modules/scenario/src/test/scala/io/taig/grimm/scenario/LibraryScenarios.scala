package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.{*, given}

import java.time.Instant

/** The fixture library as an event model, with scenarios that every runner has to pass. */
object LibraryScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val librarian: Author = Author(member = Some(MemberId("librarian")))
  val supplied = (now = Instant.EPOCH, loan = loanId)

  val library = EventModel("Library")(events, commands = (borrow, move, peek, giveBack, donate, exchange))

  def text(value: String): Json = Json.fromString(value)

  val commands: List[Scenario.Command] = List(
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
    scenario(donate, "A rare gift of two members carries a tag for each donor, and both bare tags")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 9)))
      .when(Donated(BookId("1"), front, donors = Set(alice, bob), rare = true), librarian)
      .thenAccepted(List(donated(Donated(BookId("1"), front, donors = Set(alice, bob), rare = true)))),
    scenario(donate, "A common gift carries only the bare tag every gift carries")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 9)))
      .when(Donated(BookId("1"), front, donors = Set(alice), rare = false), librarian)
      .thenAccepted(List(donated(Donated(BookId("1"), front, donors = Set(alice), rare = false)))),
    scenario(donate, "Every donor's loans are read, so one with a book out is refused")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 9)),
        borrowed(Borrowed(bob, BookId("2"), Location(front))),
        borrowed(Borrowed(alice, BookId("3"), Location(back))),
        returned(Returned(BookId("3"), back, member = Some(alice)))
      )
      .when(Donated(BookId("1"), front, donors = Set(alice, bob), rare = false), librarian)
      .thenRejected(Owing(bob)),
    scenario(donate, "decide reads the metadata, so a gift nobody known accepts is refused")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 9)))
      .when(Donated(BookId("1"), front, donors = Set(alice), rare = false), Author(member = None))
      .thenRejected(Unaccepted),
    scenario(giveBack, "A book dropped in the box is returned without reading anyone's loans")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
      .when(Returned(BookId("1"), front, member = None), librarian)
      .thenAccepted(List(returned(Returned(BookId("1"), front, member = None)))),
    scenario(giveBack, "A member with nothing out has nothing to return")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        borrowed(Borrowed(bob, BookId("1"), Location(front)))
      )
      .when(Returned(BookId("1"), front, member = Some(alice)), librarian)
      .thenRejected(NothingToReturn),
    scenario(exchange, "An exchange returns to one shelf and borrows from another, in one append")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        shelfBuilt(ShelfBuilt(back, capacity = 1)),
        borrowed(Borrowed(alice, BookId("1"), Location(front)))
      )
      .when(Exchange(alice, back = BookId("1"), take = BookId("2"), from = front, to = back), librarian)
      .thenAccepted(
        List(
          returned(Returned(BookId("1"), front, member = Some(alice))),
          borrowed(Borrowed(alice, BookId("2"), Location(back)))
        )
      ),
    scenario(exchange, "Each nested read folds its own shelf, so a full shelf to borrow from refuses the exchange")
      .givenEvents(
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        shelfBuilt(ShelfBuilt(back, capacity = 1)),
        borrowed(Borrowed(alice, BookId("1"), Location(front))),
        borrowed(Borrowed(bob, BookId("3"), Location(back)))
      )
      .when(Exchange(alice, back = BookId("1"), take = BookId("2"), from = front, to = back), librarian)
      .thenRejected(ShelfFull),
    scenario(peek, "A command that emits nothing is accepted with its reply")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
      .when(Borrow(alice, BookId("1"), front), librarian)
      .thenAccepted(Nil),
    scenario(borrow, "A decision reads every version of an event type, each upcast to the current one")
      .givenStored(
        shelfBuilt,
        version = 1,
        Json.obj("shelf" -> text("front"), "rows" -> Json.fromInt(1), "perRow" -> Json.fromInt(2))
      )
      .givenStored(
        borrowed,
        version = 1,
        Json.obj("member" -> text("bob"), "book" -> text("2"), "shelf" -> text("front"))
      )
      .givenEvents(borrowed(Borrowed(bob, BookId("3"), Location(front))))
      .when(Borrow(alice, BookId("1"), front), librarian, supplied)
      .thenRejected(ShelfFull),
    scenario(donate, "An old event's tags are derived from its upcast data, which may read its metadata")
      .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 9)), borrowed(Borrowed(alice, BookId("3"), Location(back))))
      // Recorded before returns named who brought the book back, which was the author: alice
      .givenStored(returned, version = 1, Json.obj("book" -> text("3"), "shelf" -> text("back")))
      .when(Donated(BookId("1"), front, donors = Set(alice), rare = false), Author(member = Some(alice)))
      .thenAccepted(List(donated(Donated(BookId("1"), front, donors = Set(alice), rare = false)))),
    scenario(borrow, "A field the current version doesn't know is ignored")
      .givenStored(
        shelfBuilt,
        version = 3,
        Json.obj("shelf" -> text("front"), "capacity" -> Json.fromInt(1), "colour" -> text("red"))
      )
      .when(Borrow(alice, BookId("1"), front), librarian, supplied)
      .thenAccepted(List(borrowed(Borrowed(alice, BookId("1"), Location(front)))), loanId)
  )

  val decodes: List[Scenario.Decode] = List(
    scenario(shelfBuilt, "A version 1 shelf holds as many books as its rows have places")
      .givenStored(
        version = 1,
        Json.obj("shelf" -> text("front"), "rows" -> Json.fromInt(3), "perRow" -> Json.fromInt(4)),
        librarian
      )
      .thenDecodes(ShelfBuilt(front, capacity = 12)),
    scenario(shelfBuilt, "An older version's reader ignores a field it doesn't know too")
      .givenStored(
        version = 2,
        Json.obj("shelf" -> text("front"), "places" -> Json.fromInt(5), "colour" -> text("red")),
        librarian
      )
      .thenDecodes(ShelfBuilt(front, capacity = 5)),
    scenario(shelfBuilt, "A version 2 shelf's places are its capacity")
      .givenStored(version = 2, Json.obj("shelf" -> text("front"), "places" -> Json.fromInt(5)), librarian)
      .thenDecodes(ShelfBuilt(front, capacity = 5)),
    scenario(shelfBuilt, "The current version decodes as it is, ignoring a field it doesn't know")
      .givenStored(
        version = 3,
        Json.obj("shelf" -> text("front"), "capacity" -> Json.fromInt(1), "colour" -> text("red")),
        librarian
      )
      .thenDecodes(ShelfBuilt(front, capacity = 1)),
    scenario(returned, "A version 1 return was brought back by its author")
      .givenStored(version = 1, Json.obj("book" -> text("3"), "shelf" -> text("back")), Author(member = Some(alice)))
      .thenDecodes(Returned(BookId("3"), back, member = Some(alice))),
    scenario(returned, "A version 1 return through the drop box was brought back by nobody known")
      .givenStored(version = 1, Json.obj("book" -> text("3"), "shelf" -> text("back")), Author(member = None))
      .thenDecodes(Returned(BookId("3"), back, member = None))
  )

  val all: List[Scenario.Command | Scenario.Decode] = commands ++ decodes
