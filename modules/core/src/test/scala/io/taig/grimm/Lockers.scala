package io.taig.grimm

import io.taig.grimm.Fixture.{*, given}
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** Constraints in the library: a member holds at most one claim on each locker, and a label names at most one book on
  * each shelf. Just enough to exercise the constraint guard without the sample.
  */
object Lockers:
  final case class LockerId(value: String)
  final case class LabelText(value: String)

  val lockerId: Json.Primitive.Text[LockerId] = string.to[LockerId]
  val labelText: Json.Primitive.Text[LabelText] = string.to[LabelText]

  val Locker = tagType("Locker", lockerId)
  val Label = tagType("Label", labelText)
  val Book = tagType("Book", bookId)

  final case class LockerTaken(locker: LockerId, member: MemberId)
  final case class LockerFreed(locker: LockerId, member: MemberId)
  final case class LockerHandedOver(locker: LockerId, from: MemberId, to: MemberId)
  final case class MemberLeft(member: MemberId)
  final case class BookLabelled(book: BookId, shelf: ShelfId, label: LabelText)

  val lockerTaken = event("LockerTaken")((field("locker", lockerId) :* field("member", memberId)).to[LockerTaken])
    .tags(event => (Locker.of(event.locker), Member.of(event.member)))

  val lockerFreed = event("LockerFreed")((field("locker", lockerId) :* field("member", memberId)).to[LockerFreed])
    .tags(event => (Locker.of(event.locker), Member.of(event.member)))

  /** Releases the locker from one member and claims it for another, in one event. */
  val lockerHandedOver = event("LockerHandedOver")(
    (field("locker", lockerId) :* field("from", memberId) :* field("to", memberId)).to[LockerHandedOver]
  ).tags(event => (Locker.of(event.locker), Member.of(event.from), Member.of(event.to)))

  /** Names only the member, and frees every locker they hold. */
  val memberLeft =
    event("MemberLeft")(field("member", memberId).toRecord.to[MemberLeft]).tags(event => Member.of(event.member))

  val bookLabelled = event("BookLabelled")(
    (field("book", bookId) :* field("shelf", shelfId) :* field("label", labelText)).to[BookLabelled]
  ).tags(event => (Book.of(event.book), Shelf.of(event.shelf), Label.of(event.label)))

  val events = Events(lockerTaken, lockerFreed, lockerHandedOver, memberLeft, bookLabelled)

  val Occupancy = unique("Occupancy", value = Locker, holder = Member)
    .claimedBy(lockerTaken)(value = _.locker, holder = _.member)
    .claimedBy(lockerHandedOver)(value = _.locker, holder = _.to)
    .releasedBy(lockerFreed)(value = _.locker, holder = _.member)
    .releasedBy(lockerHandedOver)(value = _.locker, holder = _.from)
    .releasedBy(memberLeft)(holder = _.member)
    .rejects("LockerOccupied")

  /** Scoped by the shelf: the same label may name a book on every shelf. Never released. */
  val Labels = atMostOne("Labels", value = (Label, Shelf), holder = Book)
    .claimedBy(bookLabelled)(value = event => (event.label, event.shelf), holder = _.book)
    .rejects("LabelTaken")

  final case class Take(locker: LockerId, member: MemberId)

  val taking: Json.Record[Take] = (field("locker", lockerId) :* field("member", memberId)).to[Take]

  /** Claims the locker without reading anything, so only the guard keeps it to one member. */
  val take = command("Take", input = taking)
    .emits(lockerTaken)
    .decide((input, _, _, _) => Right(Accept(List(lockerTaken(LockerTaken(input.locker, input.member))), ())))

  /** Finds the member holding the locker, and claims it only if nobody does. Replies with the holder. */
  val claim = command("Claim", input = taking, reply = memberId)
    .reads(input => (holder = Occupancy.holder.of(input.locker)))
    .emits(lockerTaken)
    .decide: (input, state, _, _) =>
      state.holder match
        case Some(holder) => Right(Accept(Nil, holder))
        case None         => Right(Accept(List(lockerTaken(LockerTaken(input.locker, input.member))), input.member))

  final case class Swap(locker: LockerId, from: MemberId, to: MemberId, freeFirst: Boolean)

  val swapping: Json.Record[Swap] =
    (field("locker", lockerId) :* field("from", memberId) :* field("to", memberId) :* field("freeFirst", boolean))
      .to[Swap]

  /** Hands the locker over in two events, freeing it first or taking it first. */
  val swap = command("Swap", input = swapping)
    .emits(lockerFreed, lockerTaken)
    .decide: (input, _, _, _) =>
      val freed = lockerFreed(LockerFreed(input.locker, input.from))
      val taken = lockerTaken(LockerTaken(input.locker, input.to))
      Right(Accept(if input.freeFirst then List(freed, taken) else List(taken, freed), ()))

  final case class HandOver(locker: LockerId, from: MemberId, to: MemberId)

  val handOver = command(
    "HandOver",
    input = (field("locker", lockerId) :* field("from", memberId) :* field("to", memberId)).to[HandOver]
  )
    .emits(lockerHandedOver)
    .decide((input, _, _, _) =>
      Right(Accept(List(lockerHandedOver(LockerHandedOver(input.locker, input.from, input.to))), ()))
    )

  val leave = command("Leave", input = field("member", memberId).toRecord.to[MemberLeft])
    .emits(memberLeft)
    .decide((input, _, _, _) => Right(Accept(List(memberLeft(input)), ())))

  val label = command(
    "Label",
    input = (field("book", bookId) :* field("shelf", shelfId) :* field("label", labelText)).to[BookLabelled]
  )
    .emits(bookLabelled)
    .decide((input, _, _, _) => Right(Accept(List(bookLabelled(input)), ())))

  val model = EventModel("Lockers")(
    events,
    constraints = (Occupancy, Labels),
    commands = (take, claim, swap, handOver, leave, label)
  )
