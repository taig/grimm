package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.Checks.MemberPresence
import io.taig.grimm.Checks.ShelfPresence
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Rejected
import io.taig.grimm.command
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** A command that isn't given its schemas, as only its scenarios need them: declared with the type of its input alone,
  * it executes like any other. Its input and its reply hold functions, which no schema describes.
  */
object WithoutSchemas:
  /** A member borrows the book that `pick` answers with for the number of books taken from the shelf. */
  final case class Browse(member: MemberId, shelf: ShelfId, pick: Int => BookId)

  /** What the member may do with the book they borrowed. */
  final case class Receipt(cite: String => String)

  val browse = command[Browse]("Browse")
    .reads(Lending)(input => (member = input.member, shelf = input.shelf))
    .emits(borrowed)
    .rejects(MemberPresence.refusals, (ShelfPresence.refusals, TooManyLoans))
    .decide: (input, state, _, _) =>
      for
        _ <- Either.cond(state.shelf.capacity > 0, (), ShelfPresence.Unknown)
        _ <- Either.cond(state.shelf.taken < state.shelf.capacity, (), ShelfFull)
        _ <- Either.cond(state.loans == 0, (), MemberPresence.Suspended(input.member))
      yield
        val book = input.pick(state.shelf.taken)
        val receipt = Receipt(quote => s"$quote, ${book.value}")
        Accept(List(borrowed(Borrowed(input.member, book, Location(input.shelf)))), receipt)

  val model = EventModel("Browsing")(events, commands = browse)

  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val librarian: Author = Author(member = None)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    suite("Commands without schemas")(
      test("a command executes with an input and a reply that no schema describes"):
        val browsing = Browse(alice, front, taken => BookId(s"book-$taken"))
        Conformance
          .store(database, model)
          .use: store =>
            for
              _ <- store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 2)))
              accepted <- store.execute(browse)(browsing, librarian)
            yield assertTrue(
              accepted.map(_.events.map(_.data)) == Right(List(Borrowed(alice, BookId("book-0"), Location(front)))),
              accepted.map(_.reply.cite("To be")) == Right("To be, book-0")
            )
      ,
      test("a command returns a rejection of any group it lists, typed by its declaration"):
        Conformance
          .store(database, model)
          .use: store =>
            def browsing(member: MemberId, shelf: ShelfId) =
              store.execute(browse)(Browse(member, shelf, _ => BookId("1")), librarian)
            for
              unknown <- browsing(alice, front)
              _ <- store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 2)))
              _ <- browsing(alice, front)
              suspended <- browsing(alice, front)
              _ <- browsing(bob, front)
              full <- browsing(bob, front)
              // The data of a rejection is typed, as the command's rejections are the union of what its groups hold
              member = suspended.left.toOption.collect { case Rejected.Of(MemberPresence.Suspended, member) => member }
            yield assertTrue(
              unknown == Left(ShelfPresence.Unknown),
              member == Some(alice),
              full == Left(ShelfFull)
            )
    )
