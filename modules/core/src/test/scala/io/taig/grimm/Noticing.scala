package io.taig.grimm

import io.taig.grimm.Fixture.{*, given}
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

import java.util.UUID

/** The library notices its members of books by automation: a member who has more than one book out is noticed of each
  * book they borrow, and the first donor of a rare gift of the book they gave. A member is noticed of a book once, and
  * only a member who joined is noticed at all.
  */
object Noticing:
  final case class Noticed(id: UUID, member: MemberId, book: BookId)

  val noticed = event("Noticed")(
    (field("id", uuid) :* field("member", memberId) :* field("book", bookId)).to[Noticed]
  ).tags(e => Member.of(e.member))

  val events = Fixture.events ++ Events(noticed)

  /** The books each member was noticed of. */
  val Notices = projection("Notices", by = Member)(Set.empty[BookId]).on(noticed)((books, e) => books + e.data.book)

  /** Whether each member joined. */
  val Membership = projection("Membership", by = Member)(false).on(joined)((_, _) => true)

  final case class Notice(member: MemberId, book: BookId)

  val notice: Json.Record[Notice] = (field("member", memberId) :* field("book", bookId)).to[Notice]

  val AlreadyNoticed = rejection("AlreadyNoticed")
  val NoMember = rejection("NoMember", memberId)

  val noticing = command("Notice", input = notice)
    .reads(i => (notices = Notices.of(i.member), joined = Membership.of(i.member)))
    .emits(noticed)
    .rejects(AlreadyNoticed, NoMember)
    .supplies((id = fresh(uuid), now = now))
    .decide: (input, state, supplied, _) =>
      if !state.joined then Left(NoMember(input.member))
      else if state.notices.contains(input.book) then Left(AlreadyNoticed)
      else Right(Accept(List(noticed(Noticed(supplied.id, input.member, input.book))), ()))

  /** Who the automations issue their commands as. */
  val automaton: Author = Author(member = None)

  /** Notices a member who has more than one book out, the one just borrowed among them, of each book they borrow. */
  val noticeLoans = automation("NoticeLoans")
    .triggeredBy(borrowed)
    .reads(e => (loans = Loans.of(e.member)))
    .issues(noticing)((event, state, _) => Option.when(state.loans > 1)(Notice(event.data.member, event.data.book)))
    .drops(AlreadyNoticed, Conflict)
    .metadata(_ => automaton)

  /** The shelf a gift went to. */
  val Giving = decisionModel("Giving", (shelf = Shelf)).reads(p => (shelf = Shelves.of(p.shelf)))

  /** Notices the first donor of a rare gift to a built shelf of the book they gave, as whoever recorded the gift. */
  val noticeRareGifts = automation("NoticeRareGifts")
    .triggeredBy(donated, Rare)
    .reads(Giving)(e => (shelf = e.shelf))
    .issues(noticing): (event, state, _) =>
      Option
        .when(state.shelf.capacity > 0)(event.data.donors.minByOption(_.value))
        .flatten
        .map(Notice(_, event.data.book))
    .metadata(_.metadata)

  /** A bell at the front desk, rung with the book lent: it answers nothing but that it rang. */
  val Bell = port("Bell", request = bookId)

  /** Rings the bell for every book lent. */
  val ringLoans = automation("RingLoans").triggeredBy(borrowed).calls(Bell)((event, _) => Some(event.data.book))

  /** Rings the bell for a book lent to a member not noticed of it yet, then notices them of it. */
  val ringUnnoticed = automation("RingUnnoticed")
    .triggeredBy(borrowed)
    .reads(e => (notices = Notices.of(e.member)))
    .calls(Bell)((event, state) => Option.unless(state.notices.contains(event.data.book))(event.data.book))
    .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
    .drops(AlreadyNoticed, Conflict)
    .metadata(_ => automaton)

  /** The bell's automations: one that calls it alone, and one that issues a command after the call. */
  val bells = EventModel("Bells")(events, EmptyTuple, noticing, EmptyTuple, (ringLoans, ringUnnoticed))

  val model = EventModel("Noticing")(
    events,
    constraints = EmptyTuple,
    commands = noticing,
    readModels = EmptyTuple,
    automations = (noticeLoans, noticeRareGifts)
  )
