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
      .thenUndropped(NoMember(bob)),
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

  /** The bell's automations, with reaction scenarios of a port: one for each step a call can lead to. */
  val rings: List[Scenario.Reaction] = List(
    scenario(ringLoans, "The bell is rung with the book lent, and nothing is issued")
      .givenEvents(joined(Joined(alice)))
      .when(lend(alice, "1"), librarian)
      .answering(BookId("1"), ())
      .thenCalled(BookId("1")),
    scenario(ringLoans, "A bell the port table doesn't answer for the book stops the automation at the loan")
      .givenEvents(joined(Joined(alice)))
      .when(lend(alice, "1"), librarian)
      .answering(BookId("2"), ())
      .thenUnanswered(BookId("1")),
    scenario(ringUnnoticed, "A book lent to a member not noticed of it rings the bell, then notices them")
      .givenEvents(joined(Joined(alice)))
      .when(lend(alice, "1"), librarian, supplied)
      .answering(BookId("1"), ())
      .thenIssued(BookId("1"), List(noticed(Noticed(id, alice, BookId("1")))), automaton),
    scenario(ringUnnoticed, "A book the member was noticed of already is skipped before the bell rings")
      .givenEvents(joined(Joined(alice)), noticed(Noticed(id, alice, BookId("1"))))
      .when(lend(alice, "1"), librarian, supplied)
      .thenSkipped,
    scenario(ringUnnoticed, "A borrower who never joined rings the bell, then stops at the rejection it doesn't drop")
      .when(lend(bob, "1"), librarian, supplied)
      .answering(BookId("1"), ())
      .thenUndropped(BookId("1"), NoMember(bob))
  )

  /** A scenario of an automation whose request throws, which no outcome can expect: it is unreactable. */
  val unreactable: Scenario.Reaction = scenario(ringBroken, "A bell whose request throws is unreactable")
    .when(lend(alice, "1"), librarian)
    .answering(BookId("1"), ())
    .thenCalled(BookId("1"))

  /** A scenario of an automation whose command throws, which is the command's failure, not the automation's: it passes
    * through the runner as it does in a command scenario.
    */
  val snapped: Scenario.Reaction = scenario(noticeSnapped, "A notice whose command throws fails as the command does")
    .when(lend(alice, "1"), librarian)
    .thenSkipped
