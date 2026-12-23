package io.taig.grimm.scenario

import io.taig.grimm.Announcing.*
import io.taig.grimm.ClubId
import io.taig.grimm.Clubs.BookGiven
import io.taig.grimm.Clubs.bookGiven
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.Introduced
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.Profile
import io.taig.grimm.Fixture.introduced
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Noticing.Noticed
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Noticing.noticed
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.scenario.ClubScenarios.*
import io.taig.grimm.scenario.NoticingScenarios.id
import io.taig.grimm.scenario.NoticingScenarios.supplied

/** The fixture's automations that read in steps, with reaction scenarios that every runner has to pass: what a step
  * reads by is one key, an optional one or several, present or absent, in the automation's own steps and in those of
  * the named model it reads.
  */
object AnnouncingScenarios:
  /** An event of the event model these automations belong to. */
  type Announced = Emitted[EventModel.EventTypeNames[model.type] & String]

  /** `member` introduces themself, with the phone number they give, if any. */
  def introducing(member: MemberId, phone: Option[String]): Emitted["Introduced"] =
    introduced(Introduced(member, Profile(Revealed(member, member.value), phone.map(Revealed(member, _)))))

  /** The card for the membership of `member` in `club` is ready. */
  def cardFor(member: MemberId, club: ClubId): Emitted["CardPrinted"] =
    cardPrinted(CardPrinted(membership(member, club)))

  /** Alice and bob are in the chess club, which owns a book, and both gave a phone number. */
  val reachable: List[Announced] =
    (founded :+ joining(bob, chess)) ++ List(introducing(alice, Some("1")), introducing(bob, Some("2")))

  val reactions: List[Scenario.Reaction] = List(
    scenario(announceCard, "A member whose card is ready is phoned, found by the membership it is for")
      .givenEvents(reachable*)
      .when(cardFor(bob, chess), librarian)
      .answering(Call(List("2"), "bob in chess"), ())
      .thenCalled(Call(List("2"), "bob in chess")),
    scenario(announceCard, "A card for a membership that ended names no member any more, so nobody is phoned")
      .givenEvents((reachable :+ leaving(bob, chess))*)
      .when(cardFor(bob, chess), librarian)
      .thenSkipped,
    scenario(announceCard, "A card for a membership that nobody ever had is skipped, too")
      .givenEvents(reachable*)
      .when(cardFor(bob, poetry), librarian)
      .thenSkipped,
    scenario(announceCard, "A member who gave no phone number isn't phoned")
      .givenEvents((founded :+ introducing(alice, phone = None))*)
      .when(cardFor(alice, chess), librarian)
      .thenSkipped,
    scenario(announceBook, "Everybody in a club who gave a phone number is phoned about a book the club was given")
      .givenEvents((reachable ++ List(joining(MemberId("carol"), chess), joining(MemberId("dave"), poetry)))*)
      .when(bookGiven(BookGiven(other, chess)), librarian)
      .answering(Call(List("1", "2"), "2"), ())
      .thenCalled(Call(List("1", "2"), "2")),
    scenario(announceBook, "A book given to a club nobody is in is skipped")
      .givenEvents(reachable*)
      .when(bookGiven(BookGiven(other, poetry)), librarian)
      .thenSkipped,
    scenario(noticeStrangers, "Whoever borrows a club's book without being in the club is noticed, by a named model")
      .givenEvents((founded :+ joined(Joined(bob)))*)
      .when(borrowing(bob, book), librarian, supplied)
      .thenIssued(List(noticed(Noticed(id, bob, book))), automaton),
    scenario(noticeStrangers, "A club's member who borrows its book is skipped")
      .givenEvents((reachable :+ joined(Joined(bob)))*)
      .when(borrowing(bob, book), librarian, supplied)
      .thenSkipped,
    scenario(noticeStrangers, "A book that no club owns has nobody it is lent by, so its borrower is skipped")
      .givenEvents((founded :+ joined(Joined(bob)))*)
      .when(borrowing(bob, other), librarian, supplied)
      .thenSkipped
  )

  /** A scenario of an automation whose second step reads through a fold that throws: it is unreactable. */
  val unreactable: Scenario.Reaction = scenario(announceSmudged, "A phone number that can't be read is unreactable")
    .givenEvents(reachable*)
    .when(cardFor(alice, chess), librarian)
    .thenSkipped
