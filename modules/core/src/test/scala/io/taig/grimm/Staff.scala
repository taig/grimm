package io.taig.grimm

import io.taig.grimm.Fixture.{*, given}
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** At-least-one constraints in the library: there is always a librarian, and every shelf someone curates keeps a
  * curator. Just enough to exercise the guard of released values without the sample.
  */
object Staff:
  /** Carried by the events that concern a librarian, so the librarians are one global group. */
  val Librarian = tagType("Librarian")

  final case class LibrarianHired(member: MemberId)
  final case class LibrarianDismissed(member: MemberId)
  final case class CuratorAssigned(shelf: ShelfId, member: MemberId)
  final case class CuratorRemoved(shelf: ShelfId, member: MemberId)
  final case class MemberResigned(member: MemberId)

  val hiring: Json.Record[LibrarianHired] = field("member", memberId).toRecord.to[LibrarianHired]

  val librarianHired = event("LibrarianHired")(hiring).tags(event => (Member.of(event.member), Librarian.always))

  val librarianDismissed = event("LibrarianDismissed")(field("member", memberId).toRecord.to[LibrarianDismissed])
    .tags(event => (Member.of(event.member), Librarian.always))

  val assigning: Json.Record[CuratorAssigned] =
    (field("shelf", shelfId) :* field("member", memberId)).to[CuratorAssigned]

  val curatorAssigned =
    event("CuratorAssigned")(assigning).tags(event => (Shelf.of(event.shelf), Member.of(event.member)))

  val curatorRemoved = event("CuratorRemoved")(
    (field("shelf", shelfId) :* field("member", memberId)).to[CuratorRemoved]
  ).tags(event => (Shelf.of(event.shelf), Member.of(event.member)))

  /** Names only the member, and gives up everything they hold. */
  val memberResigned = event("MemberResigned")(field("member", memberId).toRecord.to[MemberResigned])
    .tags(event => Member.of(event.member))

  val events = Events(librarianHired, librarianDismissed, curatorAssigned, curatorRemoved, memberResigned)

  /** The last librarian can't be dismissed, nor resign. `Librarian` is bare, so this is one global group. */
  val Librarians = atLeastOne("Librarians", value = Librarian, holder = Member)
    .claimedBy(librarianHired)(holder = _.member)
    .releasedBy(librarianDismissed)(holder = _.member)
    .releasedBy(memberResigned)(holder = _.member)
    .rejects("LastLibrarian")

  /** A shelf someone curates keeps a curator. */
  val Curators = atLeastOne("Curators", value = Shelf, holder = Member)
    .claimedBy(curatorAssigned)(value = _.shelf, holder = _.member)
    .releasedBy(curatorRemoved)(value = _.shelf, holder = _.member)
    .releasedBy(memberResigned)(holder = _.member)
    .rejects("LastCurator")

  val hire = command("Hire", input = hiring)
    .emits(librarianHired)
    .decide((input, _, _, _) => Right(Accept(List(librarianHired(input)), ())))

  val dismiss = command("Dismiss", input = field("member", memberId).toRecord.to[LibrarianDismissed])
    .emits(librarianDismissed)
    .decide((input, _, _, _) => Right(Accept(List(librarianDismissed(input)), ())))

  val resign = command("Resign", input = field("member", memberId).toRecord.to[MemberResigned])
    .emits(memberResigned)
    .decide((input, _, _, _) => Right(Accept(List(memberResigned(input)), ())))

  val remove = command("Remove", input = (field("shelf", shelfId) :* field("member", memberId)).to[CuratorRemoved])
    .emits(curatorRemoved)
    .decide((input, _, _, _) => Right(Accept(List(curatorRemoved(input)), ())))

  final case class Replace(shelf: ShelfId, from: MemberId, to: MemberId, removeFirst: Boolean)

  /** Replaces one curator by another in two events, removing first or assigning first. */
  val replace = command(
    "Replace",
    input =
      (field("shelf", shelfId) :* field("from", memberId) :* field("to", memberId) :* field("removeFirst", boolean))
        .to[Replace]
  )
    .emits(curatorRemoved, curatorAssigned)
    .decide: (input, _, _, _) =>
      val removed = curatorRemoved(CuratorRemoved(input.shelf, input.from))
      val assigned = curatorAssigned(CuratorAssigned(input.shelf, input.to))
      Right(Accept(if input.removeFirst then List(removed, assigned) else List(assigned, removed), ()))

  val model = EventModel("Staff")(
    events,
    constraints = (Librarians, Curators),
    commands = (hire, dismiss, resign, remove, replace)
  )
