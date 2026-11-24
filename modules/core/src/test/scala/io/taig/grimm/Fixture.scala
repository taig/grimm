package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

import java.util.UUID

/** A minimal library: members borrow books, and a shelf holds a fixed number of them. Just enough to exercise
  * declarations and the pure interpreter without the sample.
  */
object Fixture:
  final case class MemberId(value: String)
  final case class ShelfId(value: String)
  final case class BookId(value: String)

  val memberId: Json.Primitive.Text[MemberId] = string.to[MemberId]
  val shelfId: Json.Primitive.Text[ShelfId] = string.to[ShelfId]
  val bookId: Json.Primitive.Text[BookId] = string.to[BookId]

  final case class Author(member: Option[MemberId])

  given Metadata[Author] = metadata(field("member", memberId).nullable.toRecord.to[Author])

  val Member = tagType("Member", memberId)
  val Shelf = tagType("Shelf", shelfId)

  final case class ShelfBuilt(shelf: ShelfId, capacity: Int)
  final case class Location(shelf: ShelfId)
  final case class Borrowed(member: MemberId, book: BookId, location: Location)
  final case class Joined(member: MemberId)

  val shelfBuilt = event("ShelfBuilt")((field("shelf", shelfId) :* field("capacity", int)).to[ShelfBuilt])
    .tags(e => Shelf.of(e.shelf))

  val location: Json.Record[Location] = field("shelf", shelfId).toRecord.to[Location]

  val borrowed = event("Borrowed")(
    (field("member", memberId) :* field("book", bookId) :* field("location", location)).to[Borrowed]
  ).tags(e => (Member.of(e.member), Shelf.of(e.location.shelf)))

  val joined = event("Joined")(field("member", memberId).toRecord.to[Joined]).tags(e => Member.of(e.member))

  val events = Events(shelfBuilt, borrowed, joined)

  final case class ShelfState(capacity: Int, taken: Int)

  val Shelves = projection("Shelves", by = Shelf)(ShelfState(capacity = 0, taken = 0))
    .on(shelfBuilt)((state, event) => state.copy(capacity = event.data.capacity))
    .on(borrowed)((state, _) => state.copy(taken = state.taken + 1))

  val Loans = projection("Loans", by = Member)(0)
    .on(borrowed)((count, _) => count + 1)

  val Lending = decisionModel("Lending", (member = Member, shelf = Shelf))
    .reads(p => (shelf = Shelves.of(p.shelf), loans = Loans.of(p.member)))

  final case class Borrow(member: MemberId, book: BookId, shelf: ShelfId)

  val ShelfFull = rejection("ShelfFull")
  val TooManyLoans = rejection("TooManyLoans", int)
  val Banned = rejection("Banned")

  val borrow = command(
    "Borrow",
    input = (field("member", memberId) :* field("book", bookId) :* field("shelf", shelfId)).to[Borrow],
    reply = uuid
  )
    .reads(Lending(i => (member = i.member, shelf = i.shelf)))
    .emits(borrowed)
    .rejects(ShelfFull, TooManyLoans)
    .supplies((now = now, loan = fresh(uuid)))
    .decide: (input, state, supplied, _) =>
      if state.shelf.taken >= state.shelf.capacity then Left(ShelfFull)
      else if state.loans >= 2 then Left(TooManyLoans(state.loans))
      else Right(Accept(List(borrowed(Borrowed(input.member, input.book, Location(input.shelf)))), supplied.loan))

  val loanId: UUID = UUID.fromString("00000000-0000-0000-0000-00000000000a")
