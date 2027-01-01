package io.taig.grimm

import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Noticing.Membership
import io.taig.grimm.Noticing.NoMember
import io.taig.grimm.Noticing.automaton
import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/** The library works off its members' wishes by job: it orders the book wished for the most urgently from a supplier,
  * and denies the wish once that failed too often. It also reminds its members of what they wished for, each time a
  * week after the last one.
  */
object Wishing:
  final case class WishId(value: String)

  val wishId: Json.Primitive.Text[WishId] = string.to[WishId]

  val Wish = tagType("Wish", wishId)

  /** Typed by otter, since a record of fields of the widened `Json[Instant]` can crash the compiler. */
  val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  /** A book that a member wishes for, which is to be ordered from `due` on. */
  final case class Wished(wish: WishId, member: MemberId, book: BookId, priority: Int, due: Instant)

  /** The book of a wish was ordered from the supplier, who gave the order its `number`. */
  final case class Ordered(id: UUID, wish: WishId, member: MemberId, book: BookId, number: Int)

  /** A wish that won't be fulfilled. */
  final case class Denied(id: UUID, wish: WishId)

  /** A member was reminded of their wishes, and will be again at `next`. */
  final case class Reminded(member: MemberId, next: Instant)

  val wished = event("Wished")(
    (field("wish", wishId) :*
      field("member", memberId) :*
      field("book", bookId) :*
      field("priority", int) :*
      field("due", instant)).to[Wished]
  ).tags(event => (Wish.of(event.wish), Member.of(event.member)))

  val ordered = event("Ordered")(
    (field("id", uuid) :*
      field("wish", wishId) :*
      field("member", memberId) :*
      field("book", bookId) :*
      field("number", int)).to[Ordered]
  ).tags(event => (Wish.of(event.wish), Member.of(event.member)))

  val denied = event("Denied")((field("id", uuid) :* field("wish", wishId)).to[Denied])
    .tags(event => Wish.of(event.wish))

  val reminded = event("Reminded")((field("member", memberId) :* field("next", instant)).to[Reminded])
    .tags(event => Member.of(event.member))

  val events = Events(joined, wished, ordered, denied, reminded)

  /** Where a wish stands: `open` until its book is ordered or it is denied. */
  final case class Standing(member: MemberId, book: BookId, priority: Int, due: Instant, open: Boolean)

  val standing: Json.Record[Standing] =
    (field("member", memberId) :*
      field("book", bookId) :*
      field("priority", int) :*
      field("due", instant) :*
      field("open", boolean)).to[Standing]

  val Wishes =
    projection("Wishes", by = Wish)(Standing(MemberId(""), BookId(""), priority = 0, Instant.EPOCH, open = false))
      .on(wished): (_, event) =>
        Standing(event.data.member, event.data.book, event.data.priority, event.data.due, open = true)
      .on(ordered)((standing, _) => standing.copy(open = false))
      .on(denied)((standing, _) => standing.copy(open = false))

  object OpenWishes extends ReadModel(Wishes, standing, version = 1, Inline):
    val byUrgency =
      lookup(wish => (Equal(wish.open, boolean), Descending(wish.priority, int))).due(wish => wish.due)
    val byTime = lookup(_ => EmptyTuple).due(wish => wish.due)
    val byBook = lookup(wish => Equal(wish.book, bookId)).paged

  /** When a member is reminded next. */
  final case class Awaiting(next: Instant)

  val awaiting: Json.Record[Awaiting] = field("next", instant).toRecord.to[Awaiting]

  /** When each member who wished for a book is reminded next. */
  val Reminding = projection("Reminding", by = Member)(Awaiting(Instant.EPOCH))
    .on(wished)((_, event) => Awaiting(event.data.due))
    .on(reminded)((_, event) => Awaiting(event.data.next))

  object Reminders extends ReadModel(Reminding, awaiting, version = 1, Inline):
    val next = lookup(_ => EmptyTuple).due(member => member.next)

  /** The books that were ordered for each member. */
  val Orders =
    projection("Orders", by = Member)(Set.empty[BookId]).on(ordered)((books, event) => books + event.data.book)

  final case class Order(wish: WishId, member: MemberId, book: BookId, number: Int)
  final case class Denial(wish: WishId, member: MemberId, book: BookId)
  final case class Reminder(member: MemberId, next: Instant)

  val AlreadyOrdered = rejection("AlreadyOrdered")
  val LongAgo = rejection("LongAgo")

  val ordering = command[Order]("Order")
    .reads(input => (orders = Orders.of(input.member), joined = Membership.of(input.member)))
    .emits(ordered)
    .rejects(AlreadyOrdered, NoMember)
    .supplies((id = fresh(uuid)))
    .decide: (input, state, supplied, _) =>
      if !state.joined then Left(NoMember(input.member))
      else if state.orders.contains(input.book) then Left(AlreadyOrdered)
      else
        val order = Ordered(supplied.id, input.wish, input.member, input.book, input.number)
        Right(Accept(List(ordered(order)), ()))

  val denying = command[Denial]("Deny")
    .reads(input => (orders = Orders.of(input.member), joined = Membership.of(input.member)))
    .emits(denied)
    .rejects(AlreadyOrdered, NoMember)
    .supplies((id = fresh(uuid), now = now))
    .decide: (input, state, supplied, _) =>
      if !state.joined then Left(NoMember(input.member))
      else if state.orders.contains(input.book) then Left(AlreadyOrdered)
      else Right(Accept(List(denied(Denied(supplied.id, input.wish))), ()))

  val reminding = command[Reminder]("Remind")
    .reads(input => (joined = Membership.of(input.member)))
    .emits(reminded)
    .rejects(NoMember, LongAgo)
    .supplies((now = now))
    .decide: (input, state, supplied, _) =>
      if !state.joined then Left(NoMember(input.member))
      else if input.next.isBefore(supplied.now) then Left(LongAgo)
      else Right(Accept(List(reminded(Reminded(input.member, input.next))), ()))

  /** The supplier of books, who answers with the number of the order, or with zero if the book is out of print. */
  val Supplier = port("Supplier", request = bookId, response = int)

  /** Orders the book of the most urgent wish, unless three were ordered for the member or it is out of print. Denies
    * the wish after the third attempt.
    */
  val orderBooks = job("OrderBooks")
    .takes(OpenWishes.byUrgency)(true)
    .reads(row => (orders = Orders.of(row.state.member)))
    .calls(Supplier)((row, state) => Option.when(state.orders.sizeIs < 3)(row.state.book))
    .issues(ordering): (row, _, number) =>
      Option.when(number > 0)(Order(row.key, row.state.member, row.state.book, number))
    .drops(AlreadyOrdered)
    .givesUp(attempts = 3)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  /** When the library opened, before which nobody was reminded. */
  val opening: Instant = Instant.parse("2000-01-01T00:00:00Z")

  /** Reminds each member of their wishes, and again a week later, as themself, but of none from before the library
    * opened.
    */
  val remindMembers = job("RemindMembers")
    .takes(Reminders.next)
    .issues(reminding): (row, _, _) =>
      Option.when(!row.state.next.isBefore(opening))(Reminder(row.key, row.state.next.plus(7, ChronoUnit.DAYS)))
    .drops(LongAgo)
    .givesUp(attempts = 1)(reminding)((row, _) => Reminder(row.key, row.state.next.plus(28, ChronoUnit.DAYS)))
    .metadata(row => Author(Some(row.key)))

  val model = EventModel("Wishing")(
    events,
    constraints = EmptyTuple,
    commands = (ordering, denying, reminding),
    readModels = (OpenWishes, Reminders),
    automations = EmptyTuple,
    jobs = (orderBooks, remindMembers)
  )

  /** Asks the supplier for every wished book, and breaks as it does. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val orderBroken = job("OrderBroken")
    .takes(OpenWishes.byUrgency)(true)
    .calls(Supplier)((_, _) => throw IllegalStateException("The order form is torn"))
    .issues(ordering)((_, _, _) => None)
    .givesUp(attempts = 1)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  /** Denies a wish, and breaks as it does. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val denyingBroken = command[Denial]("DenyBroken")
    .emits(denied)
    .decide((_, _, _, _) => throw IllegalStateException("The denial's pen snapped"))

  val denySnapped = job("DenySnapped")
    .takes(OpenWishes.byUrgency)(true)
    .issues(denyingBroken)((row, _, _) => Some(Denial(row.key, row.state.member, row.state.book)))
    .givesUp(attempts = 1)(denyingBroken)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  val broken = EventModel("WishingBroken")(
    events,
    constraints = EmptyTuple,
    commands = (ordering, denying, denyingBroken),
    readModels = OpenWishes,
    automations = EmptyTuple,
    jobs = (orderBroken, denySnapped)
  )
