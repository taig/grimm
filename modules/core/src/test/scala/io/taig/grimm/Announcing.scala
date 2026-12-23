package io.taig.grimm

import io.taig.grimm.Clubs.*
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Personal.Revealed
import io.taig.otter.component.JsonComponent.*

/** The library phones the members of its clubs by automation, which reads in steps: the event names one thing, that
  * names the next, if any, and only the last has what the call needs.
  */
object Announcing:
  final case class CardPrinted(membership: MembershipId)

  /** A member's card for a club is ready. It names only the membership, which says whose it is and may have ended. */
  val cardPrinted = event("CardPrinted")(field("membership", MembershipId.schema).toRecord.to[CardPrinted])
    .tags(event => Membership.of(event.membership))

  /** The card for the membership of `member` in `club` is ready. */
  def cardFor(member: MemberId, club: ClubId): Emitted["CardPrinted"] =
    cardPrinted(CardPrinted(membership(member, club)))

  /** `member` introduces themself, with the phone number they give, if any. */
  def introducing(member: MemberId, phone: Option[String]): Emitted["Introduced"] =
    introduced(Introduced(member, Profile(Revealed(member, member.value), phone.map(Revealed(member, _)))))

  /** The phone number each member gave the library, if they gave one. */
  val Phones = projection("Phones", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, event) => event.data.profile.phone)

  /** A call to every one of `phones`, to say what it is `about`. */
  final case class Call(phones: List[String], about: String)

  val Telephone =
    port("Telephone", request = (field("phones", collection.list(string)) :* field("about", string)).to[Call])

  /** Phones a member whose card is ready: the event names the membership, the membership its member, if it hasn't
    * ended, and the member has the phone number.
    */
  val announceCard = automation("AnnounceCard")
    .triggeredBy(cardPrinted)
    .reads(event => (membership = Enrolments.of(event.membership)))
    .thenReads(state => (phone = Phones.of(state.membership.member)))
    .calls(Telephone): (event, state) =>
      state.phone.flatten.flatMap(_.revealed).map(phone => Call(List(phone), s"${event.data.membership}"))

  /** Phones everybody in a club about a book it was given: the event names the club, the club its memberships, each of
    * those its member, and the member has the phone number. A club that nobody can be reached in is skipped.
    */
  val announceBook = automation("AnnounceBook")
    .triggeredBy(bookGiven)
    .reads(event => (club = Rosters.of(event.club)))
    .thenReads(state => (memberships = Enrolments.of(state.club.memberships)))
    .thenReads(state => (phones = Phones.of(state.memberships.each.member)))
    .calls(Telephone): (event, state) =>
      val phones = state.phones.values.toList.flatMap(_.flatMap(_.revealed)).sorted
      Option.when(phones.nonEmpty)(Call(phones, event.data.book.value))

  /** Notices whoever borrows a club's book without being in the club, which the named model finds in its own steps. */
  val noticeStrangers = automation("NoticeStrangers")
    .triggeredBy(borrowed)
    .reads(Sharing)(event => (book = event.book))
    .issues(Noticing.noticing): (event, state, _) =>
      state.loans
        .filterNot(_.contains(event.data.member))
        .map(_ => Noticing.Notice(event.data.member, event.data.book))
    .drops(Noticing.AlreadyNoticed, Conflict)
    .metadata(_ => Noticing.automaton)

  val events = Clubs.events ++ Events(joined, introduced, Noticing.noticed, cardPrinted)

  val model = EventModel("Announcing")(
    events,
    constraints = Reservations,
    commands = Noticing.noticing,
    readModels = EmptyTuple,
    automations = (announceCard, announceBook, noticeStrangers)
  )

  /** [[Phones]], through a fold that throws: a defect of its declaration. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Smudged = projection("Smudged", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, _) => throw IllegalStateException("The phone number is smudged"))

  /** Phones a member whose card is ready, by a second step that throws once it reads whom the first one found. */
  val announceSmudged = automation("AnnounceSmudged")
    .triggeredBy(cardPrinted)
    .reads(event => (membership = Enrolments.of(event.membership)))
    .thenReads(state => (phone = Smudged.of(state.membership.member)))
    .calls(Telephone)((_, state) => state.phone.flatten.flatMap(_.revealed).map(phone => Call(List(phone), "")))

  val broken = EventModel("Smudged")(events, EmptyTuple, EmptyTuple, EmptyTuple, announceSmudged)
