package io.taig.grimm.scenario

import io.taig.grimm.ClubId
import io.taig.grimm.Clubs.*
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Borrowed
import io.taig.grimm.Fixture.Location
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfBuilt
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Fixture.shelfBuilt
import io.taig.grimm.MembershipId

/** The fixture's decisions that read in steps, with scenarios that every runner has to pass: what a step reads by is
  * one key, an optional one or several, and none of them once it was lost again.
  */
object ClubScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val chess: ClubId = ClubId("chess")
  val poetry: ClubId = ClubId("poetry")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val book: BookId = BookId("1")
  val other: BookId = BookId("2")
  val librarian: Author = Author(member = Some(MemberId("librarian")))

  /** An event of the clubs' event model. */
  type Happened = Emitted[EventModel.EventTypeNames[model.type] & String]

  def membership(member: MemberId, club: ClubId): MembershipId = MembershipId(s"${member.value} in $club")

  def joining(member: MemberId, club: ClubId): Emitted["ClubJoined"] =
    clubJoined(ClubJoined(membership(member, club), club, member))

  def leaving(member: MemberId, club: ClubId): Emitted["ClubLeft"] =
    clubLeft(ClubLeft(membership(member, club), club, member))

  def borrowing(member: MemberId, book: BookId): Emitted["Borrowed"] = borrowed(Borrowed(member, book, Location(front)))

  /** Alice is alone in the chess club, which owns a book and reserved a shelf with room for one. */
  val founded: List[Happened] = List(
    shelfBuilt(ShelfBuilt(front, capacity = 1)),
    joining(alice, chess),
    shelfReserved(ShelfReserved(front, chess)),
    bookGiven(BookGiven(book, chess))
  )

  val commands: List[Scenario.Command] = List(
    scenario(quit, "A member who is in no club leaves the library")
      .when(Quit(alice), librarian)
      .thenAccepted(List(libraryLeft(LibraryLeft(alice)))),
    scenario(quit, "A member leaving the library dissolves the club they were alone in")
      .givenEvents(founded*)
      .when(Quit(alice), librarian)
      .thenAccepted(List(clubDissolved(ClubDissolved(chess)), libraryLeft(LibraryLeft(alice)))),
    scenario(quit, "A member can't leave the library while somebody else is in one of their clubs")
      .givenEvents((founded ++ List(joining(alice, poetry), joining(bob, poetry)))*)
      .when(Quit(alice), librarian)
      .thenRejected(OthersRemain(poetry)),
    scenario(quit, "A club the member left again doesn't matter")
      .givenEvents((founded ++ List(joining(alice, poetry), joining(bob, poetry), leaving(alice, poetry)))*)
      .when(Quit(alice), librarian)
      .thenAccepted(List(clubDissolved(ClubDissolved(chess)), libraryLeft(LibraryLeft(alice)))),
    scenario(quit, "A member can't leave the library while a book is out from a shelf of their club")
      .givenEvents((founded :+ borrowing(bob, other))*)
      .when(Quit(alice), librarian)
      .thenRejected(BooksOut),
    scenario(lend, "A club lends its book to a member")
      .givenEvents(founded*)
      .when(Lend(book, alice), librarian)
      .thenAccepted(List(borrowing(alice, book))),
    scenario(lend, "A book that no club owns isn't lent")
      .givenEvents(founded*)
      .when(Lend(other, alice), librarian)
      .thenRejected(NotShared),
    scenario(lend, "A club that has no shelf lends nothing")
      .givenEvents((founded :+ shelfGivenUp(ShelfGivenUp(front, chess)))*)
      .when(Lend(book, alice), librarian)
      .thenRejected(NotShared),
    scenario(lend, "A dissolved club lends nothing, though only the club is named as its shelf is given up")
      .givenEvents((founded :+ clubDissolved(ClubDissolved(chess)))*)
      .when(Lend(book, alice), librarian)
      .thenRejected(NotShared),
    scenario(lend, "A club lends nothing to somebody who isn't in it")
      .givenEvents(founded*)
      .when(Lend(book, bob), librarian)
      .thenRejected(NotInClub),
    scenario(lend, "A club's members have no more books out together than its shelf has places")
      .givenEvents((founded ++ List(joining(bob, chess), borrowing(bob, other)))*)
      .when(Lend(book, alice), librarian)
      .thenRejected(LimitReached(1))
  )
