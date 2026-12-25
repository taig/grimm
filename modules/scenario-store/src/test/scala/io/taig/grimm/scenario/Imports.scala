package io.taig.grimm.scenario

import cats.data.NonEmptyList
import fs2.Stream
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.Member
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.bookId
import io.taig.grimm.Fixture.borrowed
import io.taig.grimm.Fixture.given
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Fixture.memberId
import io.taig.grimm.ForeignEvent
import io.taig.grimm.Inline
import io.taig.grimm.Noticing.events
import io.taig.grimm.Noticing.noticeLoans
import io.taig.grimm.Noticing.noticing
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Reaction
import io.taig.grimm.Staff
import io.taig.grimm.Staff.LibrarianDismissed
import io.taig.grimm.Staff.LibrarianHired
import io.taig.grimm.Staff.librarianDismissed
import io.taig.grimm.Staff.librarianHired
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.now
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.NoticingScenarios.*
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.Store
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
import zio.test.TestClock
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant

/** The part of the conformance suite about importing a history into a store that was never opened (ADR 0044): what the
  * store opened afterwards makes of it, and which stores refuse one.
  */
object Imports:
  /** A loan as the ledger holds it: the book, when it was lent, and by whom. */
  final case class Entry(book: BookId, recorded: Instant, author: Option[MemberId])

  val entry: Json.Record[Entry] =
    (field("book", bookId) :* field("recorded", now.schema) :* field("author", memberId).nullable).to[Entry]

  /** Every loan of each member, in the order of the events. */
  val Lent = projection("Lent", by = Member)(List.empty[Entry])
    .on(borrowed)((entries, event) => entries :+ Entry(event.data.book, event.recorded, event.metadata.member))

  val Ledger = readModel(Lent, collection.list(entry), version = 1, Inline)

  /** When each member joined, if they did, delivered asynchronously. */
  val Arriving = projection("Arriving", by = Member)(Option.empty[Instant])
    .on(joined)((_, event) => Some(event.recorded))

  val Arrivals = readModel(Arriving, now.schema.nullable, version = 1, Async)

  val model = EventModel("Importing")(
    events,
    constraints = EmptyTuple,
    commands = noticing,
    readModels = (Ledger, Arrivals),
    automations = noticeLoans
  )

  /** The same events, without anything that a store would register for them but the erasure runner. */
  val bare = EventModel("Importing")(events, commands = noticing)

  val monday: Instant = Instant.parse("2019-03-04T09:30:00Z")
  val tuesday: Instant = Instant.parse("2019-03-05T17:45:00.123456Z")

  /** When every history of this suite is imported. */
  val wednesday: Instant = Instant.parse("2019-03-06T08:00:00Z")

  /** A member of the staff, who recorded an event. */
  def by(name: String): Author = Author(Some(MemberId(name)))

  /** Alice borrowed `book` on Monday, recorded by Ada. */
  def loan(book: String): Imported[Emitted["Borrowed"], Author] = Imported(lend(alice, book), monday, by("ada"))

  /** `member` joined on Monday, recorded by Ada. */
  def joining(member: MemberId): Imported[Emitted["Joined"], Author] =
    Imported(joined(Joined(member)), monday, by("ada"))

  /** `member` introduced themself as `name` on Monday, recorded by Ada. */
  def introducing(member: MemberId, name: String): Imported[Emitted["Introduced"], Author] =
    Imported(Erasing.introduce(member, name), monday, by("ada"))

  /** Another event type of the name of `joined`, which the event set doesn't hold. */
  val otherJoined = event("Joined")(joined.schema)

  /** Emits the other `Joined`, so an event model that declares it isn't valid. */
  val misnamed = command("Misname", input = joined.schema)
    .emits(otherJoined)
    .decide((input, _, _, _) => Right(Accept(List(otherJoined(input)), ())))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) =
      test(name)(TestClock.setTime(wednesday) *> database.flatMap(body))

    suite("Imports")(
      on("an event is read back with the time and the metadata it was imported with, whatever the order of the times"):
        factory =>
          for
            _ <- Import[Task](model, factory, since = monday)(
              Stream(
                List(Imported(lend(alice, "1"), tuesday, by("ada")), Imported(lend(alice, "2"), monday, by("grace")))
              )
            )
            ledger <- Store[Task](model, factory).use(_.get(Ledger, alice))
          yield assertTrue(
            ledger == List(
              Entry(BookId("1"), tuesday, Some(MemberId("ada"))),
              Entry(BookId("2"), monday, Some(MemberId("grace")))
            )
          )
      ,
      on("a store that was opened before is refused, even without an event, a read model or an automation"): factory =>
        for
          _ <- Store[Task](bare, factory).use_
          refused <- Import[Task](model, factory, since = monday)(Stream(List(loan("1")))).exit
          head <- factory.backend.use(_.head)
        yield assertTrue(
          refused == Exit.fail(Defect.Unimportable("it was opened before")),
          head == Position.start
        ),
      on("a store that holds events is refused, although it was never opened, and nothing is appended to it"):
        factory =>
          for
            _ <- Import[Task](model, factory, since = monday)(Stream(List(loan("1"))))
            before <- factory.backend.use(_.head)
            refused <- Import[Task](model, factory, since = monday)(Stream(List(loan("2")))).exit
            after <- factory.backend.use(_.head)
          yield assertTrue(refused == Exit.fail(Defect.Unimportable("it holds events")), after == before)
      ,
      on("an import of several batches is one import, in the order of the batches"): factory =>
        // As an application maps the rows of its old database, a batch without any among them
        val history: Stream[Task, List[Import.Of[model.type]]] = Stream("1", "2", "3", "4", "5")
          .map(book => Imported(lend(alice, book), recorded = monday, metadata = by("ada")))
          .chunkN(2)
          .map(_.toList)
          .intersperse(Nil)
        for
          _ <- Import[Task](model, factory, since = monday)(history)
          ledger <- Store[Task](model, factory).use(_.get(Ledger, alice))
        yield assertTrue(ledger.map(_.book.value) == List("1", "2", "3", "4", "5"))
      ,
      on("an import that fails halfway leaves no event behind, so it is run again"): factory =>
        val failure = IllegalStateException("The old database is gone")
        for
          failed <- Import[Task](model, factory, since = monday)(
            Stream(List(loan("1"))) ++ Stream.raiseError[Task](failure)
          ).exit
          head <- factory.backend.use(_.head)
          _ <- Import[Task](model, factory, since = monday)(Stream(List(loan("1")), List(loan("2"))))
          ledger <- Store[Task](model, factory).use(_.get(Ledger, alice))
        yield assertTrue(
          failed == Exit.fail(failure),
          head == Position.start,
          ledger.map(_.book.value) == List("1", "2")
        )
      ,
      on("the read models of the store opened afterwards hold the history, whatever their delivery"): factory =>
        for
          _ <- Import[Task](model, factory, since = monday)(Stream(List(joining(alice)), List(loan("1"))))
          read <- Store[Task](model, factory).use(store => store.get(Ledger, alice) <*> store.get(Arrivals, alice))
        yield assertTrue(read == (List(Entry(BookId("1"), monday, Some(MemberId("ada")))), Some(monday))),
      on("an automation doesn't react to what was imported, but does to what follows"): factory =>
        for
          _ <- Import[Task](model, factory, since = monday)(Stream(List(joining(alice), loan("1"), loan("2"))))
          reactions <- Store[Task](model, factory).use: store =>
            for
              imported <- store.step(noticeLoans)
              _ <- store.seed(by("ada"))(lend(alice, "3"))
              following <- store.step(noticeLoans)
            yield (imported, following)
          notices <- Automations.noticesIn(factory)
        yield assertTrue(
          reactions._1 == Reaction.Idle,
          reactions._2 match
            case Reaction.Issued(None, List(event)) => Automations.noticeOf(event).book == BookId("3")
            case _                                  => false
          ,
          notices == 1
        ),
      on("a store opened during an import waits for it, so it holds the whole history and reacts to none of it"):
        factory =>
          val opening = Store[Task](model, factory).use(store => store.get(Ledger, alice) <*> store.step(noticeLoans))
          for
            opened <- Promise.make[Nothing, Fiber[Throwable, (List[Entry], Reaction[?, ?])]]
            // As long as opening a store takes many times over, unless it waits
            open = opening.forkDaemon.flatMap(opened.succeed) *> Live.live(ZIO.sleep(1.second))
            _ <- Import[Task](model, factory, since = monday)(
              Stream(List(joining(alice), loan("1"))) ++ Stream.exec(open.unit) ++ Stream(List(loan("2")))
            )
            read <- opened.await.flatMap(_.join)
          yield assertTrue(read._1.map(_.book.value) == List("1", "2"), read._2 == Reaction.Idle)
      ,
      on("no constraint is checked, so a history may break one"): factory =>
        val history = List(librarianHired(LibrarianHired(alice)), librarianDismissed(LibrarianDismissed(alice)))
        for
          _ <- Import[Task](Staff.model, factory, since = monday)(Stream(history.map(Imported(_, monday, by("ada")))))
          stored <- factory.backend.use(backend =>
            backend.head.flatMap(backend.read(Query.All, Position.start, _).map(_.eventType).compile.toList)
          )
        yield assertTrue(stored == List("LibrarianHired", "LibrarianDismissed"))
      ,
      on("a personal value that was imported is encrypted, read like any other, and gone once its subject is erased"):
        factory =>
          for
            _ <- Import[Task](Erasing.model, factory, since = monday)(
              Stream(List(introducing(Erasing.ada, "Ada"), introducing(Erasing.grace, "Grace")))
            )
            stored <- factory.backend.use(backend =>
              backend.head.flatMap(backend.read(Query.All, Position.start, _).map(_.data.noSpaces).compile.toList)
            )
            read <- Store[Task](Erasing.model, factory).use: store =>
              def names =
                ZIO.foreach(List(Erasing.ada, Erasing.grace))(store.get(Erasing.Directory, _).map(_.map(_.name)))
              for
                before <- names
                found <- store.lookup(Erasing.Directory.byName)("Ada")
                _ <- store.execute(Erasing.eraseMember)(Erasing.MemberErased(Erasing.ada), by("ada")).accepted
                _ <- store.settle
                after <- names
              yield (before, found.map(_.key), after)
          yield assertTrue(
            stored.size == 2,
            !stored.exists(data => data.contains("Ada") || data.contains("Grace")),
            read._1 == List(Some(Revealed(Erasing.ada, "Ada")), Some(Revealed(Erasing.grace, "Grace"))),
            read._2 == List(Erasing.ada),
            read._3 == List(Some(Shredded(Erasing.ada)), Some(Revealed(Erasing.grace, "Grace")))
          )
      ,
      on("an erasure event that was imported erases its subject once the store's runners run"): factory =>
        val erasure = Imported(Erasing.memberErased(Erasing.MemberErased(Erasing.ada)), tuesday, by("ada"))
        for
          _ <- Import[Task](Erasing.model, factory, since = monday)(
            Stream(List(introducing(Erasing.ada, "Ada"), erasure))
          )
          name <- Store[Task](Erasing.model, factory).use: store =>
            store.settle *> store.get(Erasing.Directory, Erasing.ada).map(_.map(_.name))
        yield assertTrue(name == Some(Shredded(Erasing.ada)))
      ,
      on("an event that an open store refuses is refused, and nothing of the batches before it is appended"): factory =>
        import Roundtrips.{Installed, Named, installed, named, untagged}
        val valid = Imported(installed(Installed("a")), monday, "ada")
        def importing(last: Import.Of[Roundtrips.model.type]) =
          Import[Task](Roundtrips.model, factory, since = monday)(Stream(List(valid), List(valid, last))).exit
        for
          foreign <- importing(Imported(untagged(Installed("b")), monday, "ada"))
          unreadable <- importing(Imported(named(Named("a", "one", place = "")), monday, "ada"))
          unstorable <- importing(Imported(installed(Installed("\u0000")), monday, "ada"))
          head <- factory.backend.use(_.head)
        yield assertTrue(
          foreign == Exit.fail(ForeignEvent("Installed")),
          unreadable ==
            Exit.fail(Defect.Unreadable("Named", "its tag Place breaks primitive.text.minimum > 0 code points")),
          unstorable == Exit.fail(Defect.Unstorable("Installed", "text with U+0000")),
          head == Position.start
        )
      ,
      on("an event of before the history began is refused, one of the future too, and nothing is appended"): factory =>
        val (early, late) = (monday.minusNanos(1000), wednesday.plusNanos(1000))
        def importing(time: Instant) =
          Import[Task](model, factory, since = monday)(
            Stream(List(loan("1")), List(loan("2"), Imported(lend(alice, "3"), time, by("ada"))))
          ).exit
        def refused(time: Instant) = Exit.fail(Defect.Untimely("Borrowed", time, since = monday, now = wednesday))
        for
          before <- importing(early)
          after <- importing(late)
          head <- factory.backend.use(_.head)
        yield assertTrue(before == refused(early), after == refused(late), head == Position.start)
      ,
      on("an event of the moment the history began is kept, and so is one of the moment it is imported"): factory =>
        for
          _ <- Import[Task](model, factory, since = monday)(
            Stream(List(wednesday, monday).map(Imported(lend(alice, "1"), _, by("ada"))))
          )
          ledger <- Store[Task](model, factory).use(_.get(Ledger, alice))
        yield assertTrue(ledger.map(_.recorded) == List(wednesday, monday)),
      on("an event model that isn't valid is refused"): factory =>
        val twice = EventModel("Twice")(events, commands = misnamed)
        Import[Task](twice, factory, since = monday)(Stream.empty).exit.map: refused =>
          assertTrue(refused == Exit.fail(Defect.InvalidModel(NonEmptyList.fromListUnsafe(twice.validate))))
    )
