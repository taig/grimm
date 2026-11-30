package io.taig.grimm

import io.taig.otter.Convert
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

  /** A data subject: what a member tells the library about themself is personal. */
  val Member = subject("Member", memberId)
  val Shelf = tagType("Shelf", shelfId)

  final case class ShelfBuilt(shelf: ShelfId, capacity: Int)
  final case class Location(shelf: ShelfId)
  final case class Borrowed(member: MemberId, book: BookId, location: Location)
  final case class Joined(member: MemberId)

  /** A shelf as it was first built: rows of equally many places. */
  final case class ShelfBuiltV1(shelf: ShelfId, rows: Int, perRow: Int)

  /** A shelf with a number of places. */
  final case class ShelfBuiltV2(shelf: ShelfId, places: Int)

  /** Version 3, renamed from version 2's places. */
  val shelfBuilt = event("ShelfBuilt", version = 3)((field("shelf", shelfId) :* field("capacity", int)).to[ShelfBuilt])
    .tags(e => Shelf.of(e.shelf))
    .upcastFrom(2, (field("shelf", shelfId) :* field("places", int)).to[ShelfBuiltV2])(v2 =>
      ShelfBuilt(v2.shelf, v2.places)
    )
    .upcastFrom(1, (field("shelf", shelfId) :* field("rows", int) :* field("perRow", int)).to[ShelfBuiltV1]): v1 =>
      ShelfBuiltV2(v1.shelf, v1.rows * v1.perRow)

  val location: Json.Record[Location] = field("shelf", shelfId).toRecord.to[Location]

  /** A loan as it was first recorded, with the shelf beside the book rather than in a location. */
  final case class BorrowedV1(member: MemberId, book: BookId, shelf: ShelfId)

  val borrowed = event("Borrowed", version = 2)(
    (field("member", memberId) :* field("book", bookId) :* field("location", location)).to[Borrowed]
  ).tags(e => (Member.of(e.member), Shelf.of(e.location.shelf)))
    .upcastFrom(1, (field("member", memberId) :* field("book", bookId) :* field("shelf", shelfId)).to[BorrowedV1]):
      v1 => Borrowed(v1.member, v1.book, Location(v1.shelf))

  val joined = event("Joined")(field("member", memberId).toRecord.to[Joined]).tags(e => Member.of(e.member))

  final case class BookMoved(book: BookId, from: ShelfId, to: ShelfId)

  /** Carries two values of the tag type `Shelf`. */
  val bookMoved = event("BookMoved")(
    (field("book", bookId) :* field("from", shelfId) :* field("to", shelfId)).to[BookMoved]
  ).tags(e => (Shelf.of(e.from), Shelf.of(e.to)))

  /** Bare: a book worth more than the others. */
  val Rare = tagType("Rare")

  /** Bare: every donation carries it. */
  val Gift = tagType("Gift")

  given [A] => Convert[List[A], Set[A]]:
    override def to(list: List[A]): Set[A] = list.toSet
    override def from(set: Set[A]): List[A] = set.toList

  val memberIds: Json.Collection[Set[MemberId]] = collection.list(memberId).to[Set[MemberId]]

  /** A book given to a shelf by any number of members together. */
  final case class Donated(book: BookId, shelf: ShelfId, donors: Set[MemberId], rare: Boolean)

  val donation: Json.Record[Donated] =
    (field("book", bookId) :* field("shelf", shelfId) :* field("donors", memberIds) :* field("rare", boolean))
      .to[Donated]

  val donated = event("Donated")(donation)
    .tags(e => (Shelf.of(e.shelf), Member.each(e.donors), Rare.when(e.rare), Gift.always))

  /** A book brought back to a shelf, by a member or, through the drop box, by nobody known. */
  final case class Returned(book: BookId, shelf: ShelfId, member: Option[MemberId])

  val returning: Json.Record[Returned] =
    (field("book", bookId) :* field("shelf", shelfId) :* field("member", memberId).nullable).to[Returned]

  /** A return as it was first recorded, before the data said who brought the book back: the author did. */
  final case class ReturnedV1(book: BookId, shelf: ShelfId)

  val returned = event("Returned", version = 2)(returning)
    .tags(e => (Shelf.of(e.shelf), Member.optional(e.member)))
    .upcastFrom(1, (field("book", bookId) :* field("shelf", shelfId)).to[ReturnedV1]): (v1, recorded) =>
      Returned(v1.book, v1.shelf, recorded.metadata.member)

  /** What a member tells the library about themself, all of it personal: their name, and a phone number if they gave
    * one.
    */
  final case class Profile(name: Personal[MemberId, String], phone: Option[Personal[MemberId, String]])

  final case class Introduced(member: MemberId, profile: Profile)

  val profile: Json.Record[Profile] =
    (field("name", personal(Member, string)) :* field("phone", personal(Member, string)).nullable).to[Profile]

  val introduction: Json.Record[Introduced] = (field("member", memberId) :* field("profile", profile)).to[Introduced]

  /** Holds personal values nested in its data. */
  val introduced = event("Introduced")(introduction).tags(e => Member.of(e.member))

  val events = Events(shelfBuilt, borrowed, joined, bookMoved, donated, returned, introduced)

  final case class ShelfState(capacity: Int, taken: Int)

  val Shelves = projection("Shelves", by = Shelf)(ShelfState(capacity = 0, taken = 0))
    .on(shelfBuilt)((state, event) => state.copy(capacity = event.data.capacity))
    .on(borrowed)((state, _) => state.copy(taken = state.taken + 1))
    .on(returned)((state, _) => state.copy(taken = state.taken - 1))

  /** How many books a member has out. A book returned through the drop box carries no member. */
  val Loans = projection("Loans", by = Member)(0)
    .on(borrowed)((count, _) => count + 1)
    .on(returned)((count, _) => count - 1)

  val Lending = decisionModel("Lending", (member = Member, shelf = Shelf))
    .reads(p => (shelf = Shelves.of(p.shelf), loans = Loans.of(p.member)))

  /** How many books a shelf gained or lost by moves. A move folds once for each shelf it names, with that shelf as key.
    */
  val Stock = projection("Stock", by = Shelf)(0)
    .on(bookMoved)((stock, event, shelf) => if shelf == event.data.to then stock + 1 else stock - 1)

  val Restocking = decisionModel("Restocking", (from = Shelf, to = Shelf))
    .reads(p => (from = Stock.of(p.from), to = Stock.of(p.to)))

  /** How many books a member ever borrowed, and where they last brought one back, if they ever did. */
  final case class Visits(loans: Int, last: Option[Location])

  val visits: Json.Record[Visits] = (field("loans", int) :* field("last", location).nullable).to[Visits]

  val Visiting = projection("Visiting", by = Member)(Visits(loans = 0, last = None))
    .on(borrowed)((visits, _) => visits.copy(loans = visits.loans + 1))
    .on(returned)((visits, event) => visits.copy(last = Some(Location(event.data.shelf))))

  final case class Move(book: BookId, from: ShelfId, to: ShelfId)

  val move = command(
    "Move",
    input = (field("book", bookId) :* field("from", shelfId) :* field("to", shelfId)).to[Move]
  )
    .reads(Restocking)(i => (from = i.from, to = i.to))
    .emits(bookMoved)
    .decide((input, _, _, _) => Right(Accept(List(bookMoved(BookMoved(input.book, input.from, input.to))), ())))

  final case class Borrow(member: MemberId, book: BookId, shelf: ShelfId)

  val borrowInput: Json.Record[Borrow] =
    (field("member", memberId) :* field("book", bookId) :* field("shelf", shelfId)).to[Borrow]

  val ShelfFull = rejection("ShelfFull")
  val TooManyLoans = rejection("TooManyLoans", int)
  val Banned = rejection("Banned")

  val borrow = command("Borrow", input = borrowInput, reply = uuid)
    .reads(Lending)(i => (member = i.member, shelf = i.shelf))
    .emits(borrowed)
    .rejects(ShelfFull, TooManyLoans)
    .supplies((now = now, loan = fresh(uuid)))
    .decide: (input, state, supplied, _) =>
      if state.shelf.taken >= state.shelf.capacity then Left(ShelfFull)
      else if state.loans >= 2 then Left(TooManyLoans(state.loans))
      else Right(Accept(List(borrowed(Borrowed(input.member, input.book, Location(input.shelf)))), supplied.loan))

  /** Reads what `borrow` reads, but declares its model inline. */
  val peek = command("Peek", input = borrowInput)
    .reads(i => (shelf = Shelves.of(i.shelf), loans = Loans.of(i.member)))
    .decide((_, _, _, _) => Right(Accept(Nil, ())))

  /** Reads the member's loans only if a member brings the book back. */
  val Returning = decisionModel("Returning", (shelf = Shelf, member = Member.optional))
    .reads(p => (shelf = Shelves.of(p.shelf), loans = Loans.of(p.member)))

  val NothingToReturn = rejection("NothingToReturn")

  val giveBack = command("Return", input = returning)
    .reads(Returning)(i => (shelf = i.shelf, member = i.member))
    .emits(returned)
    .rejects(NothingToReturn)
    .decide: (input, state, _, _) =>
      if state.loans.contains(0) then Left(NothingToReturn) else Right(Accept(List(returned(input)), ()))

  /** Reads the loans of every donor. */
  val Donating = decisionModel("Donating", (shelf = Shelf, donors = Member.each))
    .reads(p => (shelf = Shelves.of(p.shelf), loans = Loans.of(p.donors)))

  /** A donor who still has books out, the first by id. */
  val Owing = rejection("Owing", memberId)

  /** Nobody known accepted the gift: the author in the metadata is no member. */
  val Unaccepted = rejection("Unaccepted")

  val donate = command("Donate", input = donation)
    .reads(Donating)(i => (shelf = i.shelf, donors = i.donors))
    .emits(donated)
    .rejects(Owing, Unaccepted)
    .decide: (input, state, _, author) =>
      state.loans.filter(_._2 > 0).keys.minByOption(_.value) match
        case Some(member)                  => Left(Owing(member))
        case None if author.member.isEmpty => Left(Unaccepted)
        case None                          => Right(Accept(List(donated(input)), ()))

  /** Lending at two shelves: the same model, nested twice under different names. */
  val Exchanging = decisionModel("Exchanging", (member = Member, from = Shelf, to = Shelf))
    .reads(p => (from = Lending(member = p.member, shelf = p.from), to = Lending(member = p.member, shelf = p.to)))

  /** A member brings `back` to the shelf `from` and takes `take` from the shelf `to`. */
  final case class Exchange(member: MemberId, back: BookId, take: BookId, from: ShelfId, to: ShelfId)

  val exchanging: Json.Record[Exchange] =
    (field("member", memberId) :*
      field("back", bookId) :*
      field("take", bookId) :*
      field("from", shelfId) :*
      field("to", shelfId)).to[Exchange]

  val exchange = command("Exchange", input = exchanging)
    .reads(Exchanging)(i => (member = i.member, from = i.from, to = i.to))
    .emits(returned, borrowed)
    .rejects(NothingToReturn, ShelfFull)
    .decide: (input, state, _, _) =>
      if state.from.loans == 0 then Left(NothingToReturn)
      else if state.to.shelf.taken >= state.to.shelf.capacity then Left(ShelfFull)
      else
        Right(
          Accept(
            List(
              returned(Returned(input.back, input.from, Some(input.member))),
              borrowed(Borrowed(input.member, input.take, Location(input.to)))
            ),
            ()
          )
        )

  val loanId: UUID = UUID.fromString("00000000-0000-0000-0000-00000000000a")
