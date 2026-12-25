package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Tag
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Defect.Retagged.Change
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*
import zio.Exit
import zio.Fiber
import zio.Promise
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.Live
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID

/** Releases that change the tags of an event type, which a store refuses if it holds an event of that type (ADR 0048).
  */
object Taggings:
  /** A loan of a book: the `note` is what the member said about it. */
  final case class Lent(book: String, member: String, guarantor: String, note: Option[Personal[String, String]])

  final case class Reserved(book: String, member: String)

  /** Who recorded an event. */
  given Metadata[String] = metadata(string)

  val Book = tagType("Book", string)
  val Member = subject("Member", string)
  val Loan = tagType("Loan")

  val note = field("note", personal(Member, string)).nullable

  val lending: Json.Record[Lent] =
    (field("book", string) :* field("member", string) :* field("guarantor", string) :* note).to[Lent]

  val reserving: Json.Record[Reserved] = (field("book", string) :* field("member", string)).to[Reserved]

  val lent = event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.member)))

  val reserved = event("Reserved")(reserving).tags(event => Book.of(event.book))

  /** How often a book was lent. */
  val Lendings = projection("Lendings", by = Book)(0).on(lent)((count, _) => count + 1)

  val Popularity = readModel(Lendings, int, version = 1, Inline)

  /** The first release. */
  val model =
    EventModel("Library")(Events(lent, reserved), constraints = EmptyTuple, commands = EmptyTuple, Popularity)

  /** Later releases, by what they changed about the tags of a loan. */
  object Later:
    val lentOnLoan = event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.member), Loan.always))

    val gained = EventModel("Library")(Events(lentOnLoan, reserved), commands = EmptyTuple)

    val lost = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => Member.of(event.member)), reserved),
      commands = EmptyTuple
    )

    /** Tags what it says is the book with the guarantor. */
    val moved = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => (Book.of(event.guarantor), Member.of(event.member))), reserved),
      commands = EmptyTuple
    )

    /** Tags the guarantor as well as the member. */
    val widened = EventModel("Library")(
      Events(
        event("Lent")(lending)
          .tags(event => (Book.of(event.book), Member.of(event.member), Member.of(event.guarantor))),
        reserved
      ),
      commands = EmptyTuple
    )

    val reordered = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => (Member.of(event.member), Book.of(event.book))), reserved),
      commands = EmptyTuple
    )

    /** A loan that needs no guarantor. */
    final case class Unguaranteed(book: String, member: String, note: Option[Personal[String, String]])

    /** The second version of a loan, tagged as the first one is. */
    val versioned = EventModel("Library")(
      Events(
        event("Lent", version = 2)((field("book", string) :* field("member", string) :* note).to[Unguaranteed])
          .tags(event => (Book.of(event.book), Member.of(event.member)))
          .upcastFrom(1, lending)(lent => Unguaranteed(lent.book, lent.member, lent.note)),
        reserved
      ),
      commands = EmptyTuple
    )

    /** Who a loan concerns. */
    final case class Parties(borrower: String, guarantor: String)

    final case class Agreed(book: String, parties: Parties, note: Option[Personal[String, String]])

    val agreeing: Json.Record[Agreed] =
      (field("book", string) :*
        field("parties", (field("borrower", string) :* field("guarantor", string)).to[Parties]) :*
        note).to[Agreed]

    /** The second version of a loan, whose member is found elsewhere in its data, but is the same one. */
    val nested = EventModel("Library")(
      Events(
        event("Lent", version = 2)(agreeing)
          .tags(event => (Book.of(event.book), Member.of(event.parties.borrower)))
          .upcastFrom(1, lending)(lent => Agreed(lent.book, Parties(lent.member, lent.guarantor), lent.note)),
        reserved
      ),
      commands = EmptyTuple
    )

    /** Tags loans and reservations differently. */
    val both = EventModel("Library")(
      Events(
        event("Lent")(lending).tags(event => (Book.of(event.guarantor), Member.of(event.member), Loan.always)),
        event("Reserved")(reserving).tags(event => Member.of(event.member))
      ),
      commands = EmptyTuple
    )

    /** Has no loans at all. */
    val unlent = EventModel("Library")(Events(reserved), commands = EmptyTuple)

    /** Tags every loan as one, and declares a new version of the read model over them. */
    val rebuilt = EventModel("Library")(
      Events(lentOnLoan, reserved),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModel(
        projection("Lendings", by = Book)(0).on(lentOnLoan)((count, _) => count + 2),
        int,
        version = 2,
        Inline
      )
    )

    /** Tags every loan as one, and declares a read model that fails to build, as it divides by zero. */
    val unbuildable = EventModel("Library")(
      Events(lentOnLoan, reserved),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModel(projection("Shares", by = Book)(0).on(lentOnLoan)((share, _) => 1 / share), int, version = 1, Inline)
    )

  val loan: Lent = Lent(book = "emma", member = "ada", guarantor = "bob", note = Some(Revealed("ada", "for Grace")))

  /** A loan as the first release stores it. */
  val stored: NewEvent = NewEvent(
    UUID(0, 1),
    "Lent",
    version = 1,
    List(Tag("Book", "emma"), Tag("Member", "ada")),
    data = io.circe.Json.obj(
      "book" -> io.circe.Json.fromString("emma"),
      "member" -> io.circe.Json.fromString("ada"),
      "guarantor" -> io.circe.Json.fromString("bob"),
      "note" -> io.circe.Json.Null
    ),
    metadata = io.circe.Json.fromString("ada"),
    recorded = Instant.EPOCH
  )

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** On a store of the first release that holds a loan. */
    def holding(name: String)(body: Backend.Factory[Task] => Task[TestResult]) =
      on(name)(factory => Store[Task](model, factory).use(_.seed("ada")(lent(loan))) *> body(factory))

    /** On a database that holds a loan, but no tagging: a store as it was before it recorded any. */
    def unrecorded(name: String)(body: Backend.Factory[Task] => Task[TestResult]) =
      on(name): factory =>
        factory.backend.use(_.appending(_.insert(NonEmptyList.one(stored), condition = None))) *> body(factory)

    /** The refusal of a release that changed the tags of a loan as `changes` say. */
    def refusal(changes: Change*): Exit[Throwable, Nothing] =
      val changed = Defect.Retagged.Changed("Lent", NonEmptyList.fromListUnsafe(changes.toList))
      Exit.fail(Defect.Retagged(NonEmptyList.one(changed)))

    val gainedLoan = refusal(Change.Gained("Loan"))

    suite("Changed tags")(
      holding("an event type that gained a tag is refused"): factory =>
        Store[Task](Later.gained, factory).use_.exit.map(refused => assertTrue(refused == gainedLoan)),
      holding("an event type that lost a tag is refused"): factory =>
        Store[Task](Later.lost, factory).use_.exit
          .map(refused => assertTrue(refused == refusal(Change.Lost("Book")))),
      holding("an event type that derives a tag from another field, or from one more, is refused"): factory =>
        for
          moved <- Store[Task](Later.moved, factory).use_.exit
          widened <- Store[Task](Later.widened, factory).use_.exit
        yield assertTrue(
          moved == refusal(Change.Moved("Book", from = Set(List("book")), to = Set(List("guarantor")))),
          widened ==
            refusal(Change.Moved("Member", from = Set(List("member")), to = Set(List("member"), List("guarantor"))))
        ),
      holding("the refusal says of every event type what changed about its tags"): factory =>
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(reserved(Reserved("emma", "ada"))))
          refused <- Store[Task](Later.both, factory).use_.either
        yield assertTrue(
          refused.left.map(_.getMessage) == Left(
            "The store holds events of event types whose tags changed: " +
              "Lent derives Book from event.guarantor instead of event.book, gained Loan; " +
              "Reserved lost Book, gained Member. " +
              "An event keeps the tags it was appended with, so give these event types their old tags back, " +
              "and declare a new event type for other ones"
          )
        ),
      holding("an event type whose tags are declared in another order starts, and so does a new version of it"):
        factory =>
          for
            reordered <- Store[Task](Later.reordered, factory).use_.exit
            versioned <- Store[Task](Later.versioned, factory).use_.exit
          yield assertTrue(reordered.isSuccess, versioned.isSuccess)
      ,
      holding("a new version that keeps what a tag is derived from in another field starts, and goes on from there"):
        factory =>
          for
            nested <- Store[Task](Later.nested, factory).use_.either
            // It is held to the field that it declares now, which no loan of the first release has
            again <- Store[Task](Later.nested, factory).use_.either
          yield assertTrue(nested == Right(()), again == Right(()))
      ,
      on("an event type that the store holds no event of starts with other tags, and is held to them from then on"):
        factory =>
          for
            _ <- Store[Task](model, factory).use(_.seed("ada")(reserved(Reserved("emma", "ada"))))
            _ <- Store[Task](Later.gained, factory).use(_.seed("ada")(Later.lentOnLoan(loan)))
            refused <- Store[Task](model, factory).use_.exit
          yield assertTrue(refused == refusal(Change.Lost("Loan")))
      ,
      holding("an event type is held to its tags even if a release in between didn't declare it"): factory =>
        for
          _ <- Store[Task](Later.unlent, factory).use_
          refused <- Store[Task](Later.gained, factory).use_.exit
          _ <- Store[Task](model, factory).use_
        yield assertTrue(refused == gainedLoan),
      unrecorded("a store that recorded no tags yet starts, and is held to them from then on"): factory =>
        for
          _ <- Store[Task](model, factory).use_
          refused <- Store[Task](Later.gained, factory).use_.exit
        yield assertTrue(refused == gainedLoan),
      on("a store is held to the tags that its history was imported with"): factory =>
        val history = Stream(List(Imported(lent(loan), recorded = Instant.EPOCH, metadata = "ada")))
        for
          _ <- Import[Task](model, factory, since = Instant.EPOCH)(history)
          refused <- Store[Task](Later.gained, factory).use_.exit
          first <- Store[Task](model, factory).use_.exit
        yield assertTrue(refused == gainedLoan, first.isSuccess)
      ,
      on("a store opened during an import is held to the tags of that import"): factory =>
        for
          opened <- Promise.make[Nothing, Fiber[Throwable, Unit]]
          // As long as opening a store takes many times over, unless it waits
          open = Store[Task](Later.gained, factory).use_.forkDaemon.flatMap(opened.succeed) *>
            Live.live(ZIO.sleep(1.second))
          _ <- Import[Task](model, factory, since = Instant.EPOCH)(
            Stream(List(Imported(lent(loan), recorded = Instant.EPOCH, metadata = "ada"))) ++ Stream.exec(open.unit)
          )
          refused <- opened.await.flatMap(_.join).exit
          first <- Store[Task](model, factory).use_.exit
        yield assertTrue(refused == gainedLoan, first.isSuccess),
      holding("a refused start changes nothing, and the release before it starts and appends again"): factory =>
        val kept = factory.backend.use(backend => (backend.versions, backend.registry, backend.eventTypes).tupled)
        for
          before <- kept
          refused <- Store[Task](Later.rebuilt, factory).use_.exit
          after <- kept
          count <- Store[Task](model, factory).use: store =>
            store.seed("ada")(lent(loan)) *> store.get(Popularity, "emma")
        yield assertTrue(refused == gainedLoan, after == before, count == 2)
      ,
      unrecorded("a start that fails for another reason holds no release to its tags"): factory =>
        for
          failed <- Store[Task](Later.unbuildable, factory).use_.either
          first <- Store[Task](model, factory).use_.exit
        yield assertTrue(
          failed.left.exists { case _: Defect.Unfoldable => true; case _ => false },
          first.isSuccess
        )
    )
