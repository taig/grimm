package io.taig.grimm.scenario

import io.taig.grimm.Fixture.*
import io.taig.grimm.Noticing.*

import java.time.Instant
import java.util.UUID

/** The fixture's automations, with reaction scenarios that every runner has to pass: one for each step a triggering
  * event can lead to.
  */
object NoticingScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val librarian: Author = Author(member = Some(MemberId("librarian")))
  val id: UUID = UUID.fromString("00000000-0000-0000-0000-0000000000b1")
  val supplied = (id = id, now = Instant.EPOCH)

  def lend(member: MemberId, book: String) = borrowed(Borrowed(member, BookId(book), Location(front)))

  val reactions: List[Scenario.Reaction] = List(
    scenario(noticeLoans, "A member who has a second book out is noticed of it")
      .givenEvents(joined(Joined(alice)), lend(alice, "1"))
      .when(lend(alice, "2"), librarian, supplied)
      .thenIssued(List(noticed(Noticed(id, alice, BookId("2")))), automaton),
    scenario(noticeLoans, "A member's first loan is skipped")
      .givenEvents(joined(Joined(alice)))
      .when(lend(alice, "1"), librarian, supplied)
      .thenSkipped,
    scenario(noticeLoans, "A book a member was noticed of already is dropped")
      .givenEvents(joined(Joined(alice)), lend(alice, "1"), noticed(Noticed(id, alice, BookId("2"))))
      .when(lend(alice, "2"), librarian, supplied)
      .thenDropped(AlreadyNoticed),
    scenario(noticeLoans, "A borrower who never joined is a rejection the automation doesn't drop, so it stops")
      .givenEvents(lend(bob, "1"))
      .when(lend(bob, "2"), librarian, supplied)
      .thenRejected(NoMember(bob)),
    scenario(noticeRareGifts, "The first donor of a rare gift to a built shelf is noticed, as whoever recorded it")
      .givenEvents(joined(Joined(alice)), joined(Joined(bob)), shelfBuilt(ShelfBuilt(front, capacity = 9)))
      .when(donated(Donated(BookId("1"), front, donors = Set(bob, alice), rare = true)), librarian, supplied)
      .thenIssued(List(noticed(Noticed(id, alice, BookId("1")))), librarian),
    scenario(noticeRareGifts, "A rare gift to a shelf that was never built is skipped, through the named model")
      .givenEvents(joined(Joined(alice)))
      .when(donated(Donated(BookId("1"), front, donors = Set(alice), rare = true)), librarian, supplied)
      .thenSkipped,
    scenario(noticeRareGifts, "A common gift lacks the bare tag that narrows the trigger, so nothing triggers")
      .givenEvents(joined(Joined(alice)), shelfBuilt(ShelfBuilt(front, capacity = 9)))
      .when(donated(Donated(BookId("1"), front, donors = Set(alice), rare = false)), librarian, supplied)
      .thenIdle
  )
