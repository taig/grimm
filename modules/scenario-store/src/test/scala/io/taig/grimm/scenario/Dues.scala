package io.taig.grimm.scenario

import io.taig.grimm.Ascending
import io.taig.grimm.Contains
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.ReadModel
import io.taig.grimm.event
import io.taig.grimm.global
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.store.Backlog
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.JsonCirce
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Gen
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.check
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.time.temporal.ChronoUnit

/** A lookup of what is due: the rows whose instant isn't later than a given time, the most urgent first.
  *
  * What a store answers with is compared with what [[Dues.urgent]] works out, which shares nothing with a store.
  */
object Dues:
  /** Something to do from `due` on. Without a `priority`, it is less urgent than anything that has one. */
  final case class Errand(
      id: String,
      due: Instant,
      priority: Option[Int] = None,
      asked: Boolean = false,
      topics: List[String] = Nil
  )

  given Metadata[Unit] = metadata(RNil)

  val ErrandId = tagType("Errand", string)

  /** Typed by otter, since a record of fields of the widened `Json[Instant]` can crash the compiler. */
  val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  val errand: Json.Record[Errand] =
    (field("id", string) :*
      field("due", instant) :*
      field("priority", int).nullable :*
      field("asked", boolean) :*
      field("topics", collection.list(string))).to[Errand]

  val noted = event("Noted")(errand).tags(event => ErrandId.of(event.id))

  val Noting = projection("Noting", by = ErrandId)(Errand("", Instant.EPOCH)).on(noted)((_, event) => event.data)

  object Open extends ReadModel(Noting, errand, version = 1, Inline):
    val byTime = lookup(_ => EmptyTuple).due(errand => errand.due)
    val byPriority = lookup(errand => Descending(errand.priority, int)).due(errand => errand.due)
    val askedFirst =
      lookup(errand => (Descending(errand.asked, boolean), Ascending(errand.priority, int))).due(errand => errand.due)
    val filtered = lookup(errand =>
      (
        Equal(errand.asked, boolean).optional,
        Descending(errand.priority, int),
        Contains(errand.topics, string).optional
      )
    ).due(errand => errand.due)

  /** The errand noted last, the one row of a read model without keys. */
  val Latest = projection("Latest", global)(Errand("", Instant.EPOCH)).on(noted)((_, event) => event.data)

  object Last extends ReadModel(Latest, errand, version = 1, Inline):
    val open = lookup(errand => Descending(errand.priority, int)).due(errand => errand.due)

  val model = EventModel("Dues")(
    Events(noted),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Open, Last)
  )

  type Of = Store[Task, model.type]

  type Row = Lookup.Row[String, Errand]

  val noon: Instant = Instant.parse("2024-01-01T12:00:00Z")

  private def minutes(count: Long): Instant = noon.plus(count, ChronoUnit.MINUTES)

  /** Whether `errand` is due at `at`, by the microsecond that each falls in. */
  private def isDue(errand: Errand, at: Instant): Boolean = micros(errand.due) <= micros(at)

  private def micros(instant: Instant): Long = Math.floorDiv(ChronoUnit.NANOS.between(noon, instant), 1000L)

  /** The ids of those of `errands` that are due at `at`, by what `urgency` ranks them by, the lowest first, then by
    * when they are due, and then by their ids. What decides last is sorted by first, so that every sort leaves what it
    * finds equal in the order of the ones before.
    */
  def urgent(errands: List[Errand], at: Instant)(urgency: (Errand => Int)*): List[String] =
    val byKey = errands.filter(isDue(_, at)).sortBy(_.id)(using Orderings.text)
    urgency.foldRight(byKey.sortBy(errand => micros(errand.due)))((rank, errands) => errands.sortBy(rank)).map(_.id)

  /** What of `errands` is due at `at`, and what later. */
  def backlog(errands: List[Errand], at: Instant): Backlog =
    def rows(errands: List[Errand]): Option[Backlog.Rows] = errands
      .map(_.due.truncatedTo(ChronoUnit.MICROS))
      .reduceOption((left, right) => if right.isBefore(left) then right else left)
      .map(first => Backlog.Rows(errands.size.toLong, first))
    val (due, later) = errands.partition(isDue(_, at))
    Backlog(rows(due), rows(later))

  /** The highest priority first, and what has none last. */
  private val highest: Errand => Int = errand => -errand.priority.getOrElse(-100)

  /** The lowest priority first, and what has none last. */
  private val lowest: Errand => Int = _.priority.getOrElse(100)

  private val askedFirst: Errand => Int = errand => if errand.asked then 0 else 1

  /** Instants that are due soon after each other, of which two only differ below the microsecond, so they tie. */
  private val instants: List[Instant] =
    List(noon.minusNanos(1), noon, noon.plusNanos(500), noon.plusNanos(1000), minutes(1), minutes(2))

  /** Errands, each under an id of its own, whose values are few, so that many tie. */
  private val errands: Gen[Any, List[Errand]] = Gen
    .listOfBounded(0, 16)(
      (
        Gen.elements("a", "B", "ﬁ", "😀") <*>
          Gen.elements(instants*) <*>
          Gen.option(Gen.elements(1, 2)) <*>
          Gen.boolean <*>
          Gen.listOfBounded(0, 2)(Gen.elements("sea", "love"))
      ).map(Errand(_, _, _, _, _))
    )
    .map(_.zipWithIndex.map((errand, index) => errand.copy(id = s"${errand.id}$index")))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    /** What `answer` finds in a fresh store that holds `errands`. */
    def seeded[A](errands: List[Errand])(answer: Of => Task[A]): Task[A] =
      Conformance.store(database, model).use(store => store.seed(())(errands.map(noted(_))*) *> answer(store))

    def on(name: String)(errands: Errand*)(answer: Of => Task[TestResult]) =
      test(name)(seeded(errands.toList)(answer))

    def keys(rows: Paged[Row]): List[String] = rows.rows.map(_.key)

    val everything = Page(size = 100)

    suite("What is due")(
      on("comes by its values, then by when it fell due, then by its key, and nothing that is due later")(
        Errand("a", minutes(-1), Some(1)),
        Errand("b", minutes(-9), None),
        Errand("c", minutes(-1), Some(2)),
        Errand("d", minutes(-2), Some(2)),
        Errand("e", minutes(1), Some(3)),
        Errand("f", minutes(-2), Some(2)),
        Errand("g", minutes(-3), Some(1))
      ): store =>
        for
          byPriority <- store.lookup(Open.byPriority)(noon, everything)
          byTime <- store.lookup(Open.byTime)(noon, everything)
          later <- store.lookup(Open.byPriority)(minutes(1), Page(size = 2))
        yield assertTrue(
          keys(byPriority) == List("d", "f", "c", "g", "a", "b"),
          keys(byTime) == List("b", "g", "d", "f", "a", "c"),
          keys(later) == List("e", "d"),
          later.next.isDefined
        ),
      on("is found at exactly the time it is due, which is told to the microsecond")(
        Errand("a", noon),
        Errand("b", noon.plusNanos(999)),
        Errand("c", noon.plusNanos(1000))
      ): store =>
        ZIO
          .foreach(List(noon.minusNanos(1), noon, noon.plusNanos(999), noon.plusNanos(1000)))(at =>
            store.lookup(Open.byTime)(at, everything).map(keys)
          )
          .map(found => assertTrue(found == List(Nil, List("a", "b"), List("a", "b"), List("a", "b", "c")))),
      on("is narrowed down by filters, and by none of those that are left out")(
        Errand("a", minutes(-1), Some(1), asked = true, List("sea")),
        Errand("b", minutes(-1), Some(2), asked = false, List("sea")),
        Errand("c", minutes(-1), None, asked = true, List("sea", "love")),
        Errand("d", minutes(-1), Some(3), asked = true, Nil),
        Errand("e", minutes(1), Some(4), asked = true, List("sea"))
      ): store =>
        def found(asked: Option[Boolean], topic: Option[String]) =
          store.lookup(Open.filtered)((asked, topic, noon), everything).map(keys)
        for
          both <- found(Some(true), Some("sea"))
          topic <- found(None, Some("sea"))
          asked <- found(Some(true), None)
          neither <- found(None, None)
        yield assertTrue(
          both == List("a", "c"),
          topic == List("b", "a", "c"),
          asked == List("d", "a", "c"),
          neither == List("d", "b", "a", "c")
        )
      ,
      on("is read on past a row, also once more of it fell due")(
        Errand("a", minutes(-2), Some(2)),
        Errand("b", minutes(-1), Some(1)),
        Errand("c", minutes(1), Some(1)),
        Errand("d", minutes(1), Some(3))
      ): store =>
        for
          first <- store.lookup(Open.byPriority)(noon, Page(size = 1))
          rest <- store.lookup(Open.byPriority)(minutes(1), Page(size = 10, first.next))
        yield assertTrue(keys(first) == List("a"), keys(rest) == List("b", "c"), rest.next.isEmpty),
      on("is the one row of a read model without keys, or nothing")(Errand("a", noon, Some(1))): store =>
        for
          before <- store.lookup(Last.open)(minutes(-1), everything)
          after <- store.lookup(Last.open)(noon, everything)
        yield assertTrue(before.rows.isEmpty, after.rows.map(_.state.id) == List("a"), after.next.isEmpty),
      on("is refused for a time that no store holds")(Errand("a", noon)): store =>
        def refused(answer: Task[Any]) = answer.either.map:
          case Left(Defect.Incomparable(id, lookup, _)) => id == Open.id && lookup == "byTime"
          case _                                        => false
        ZIO
          .foreach(List(store.lookup(Open.byTime)(Instant.MAX, everything), store.backlog(Open.byTime)(Instant.MAX)))(
            refused
          )
          .map(refused => assertTrue(refused == List(true, true)))
      ,
      on("is counted, and so is what is due later, each with when the first of them is due")(
        Errand("a", minutes(-1), Some(1)),
        Errand("b", minutes(-9), None),
        Errand("c", minutes(7), Some(2)),
        Errand("d", noon, Some(2)),
        Errand("e", minutes(3).plusNanos(1999), Some(3))
      ): store =>
        for
          now <- store.backlog(Open.byPriority)(noon)
          before <- store.backlog(Open.byPriority)(minutes(-10))
          after <- store.backlog(Open.byPriority)(minutes(7))
          // One that was due is put off until after every other one
          _ <- store.seed(())(noted(Errand("b", minutes(8))))
          postponed <- store.backlog(Open.byPriority)(minutes(7))
        yield assertTrue(
          now == Backlog(
            due = Some(Backlog.Rows(3, first = minutes(-9))),
            later = Some(Backlog.Rows(2, first = minutes(3).plusNanos(1000)))
          ),
          before == Backlog(due = None, later = Some(Backlog.Rows(5, first = minutes(-9)))),
          after == Backlog(due = Some(Backlog.Rows(5, first = minutes(-9))), later = None),
          postponed == Backlog(
            due = Some(Backlog.Rows(4, first = minutes(-1))),
            later = Some(Backlog.Rows(1, first = minutes(8)))
          )
        ),
      on("is counted among the rows that the filters match, and filters that are left out are no part of it")(
        Errand("a", minutes(-1), asked = true, topics = List("sea")),
        Errand("b", minutes(-2), asked = false, topics = List("sea")),
        Errand("c", minutes(1), asked = true),
        Errand("d", minutes(2), asked = true, topics = List("sea"))
      ): store =>
        def found(asked: Option[Boolean], topic: Option[String]) =
          store.backlog(Open.filtered)((asked, topic, noon))
        for
          both <- found(Some(true), Some("sea"))
          asked <- found(Some(true), None)
          neither <- found(None, None)
          unknown <- found(None, Some("love"))
        yield assertTrue(
          both == Backlog(Some(Backlog.Rows(1, minutes(-1))), Some(Backlog.Rows(1, minutes(2)))),
          asked == Backlog(Some(Backlog.Rows(1, minutes(-1))), Some(Backlog.Rows(2, minutes(1)))),
          neither == Backlog(Some(Backlog.Rows(2, minutes(-2))), Some(Backlog.Rows(2, minutes(1)))),
          unknown == Backlog(due = None, later = None)
        )
      ,
      on("is nothing without any rows, and neither is anything due later")(): store =>
        for
          backlog <- store.backlog(Open.byPriority)(noon)
          ofLast <- store.backlog(Last.open)(noon)
          found <- store.lookup(Open.byPriority)(noon, everything)
        yield assertTrue(
          backlog == Backlog(due = None, later = None),
          ofLast == backlog,
          found == Paged(Nil, next = None)
        ),
      on("is counted over the one row of a read model without keys")(Errand("a", noon)): store =>
        (store.backlog(Last.open)(noon) <*> store.backlog(Last.open)(minutes(-1))).map: (due, later) =>
          assertTrue(
            due == Backlog(Some(Backlog.Rows(1, noon)), later = None),
            later == Backlog(due = None, Some(Backlog.Rows(1, noon)))
          ),
      on("is counted to the first and the last time that a store holds")(
        Errand("a", Instant.parse("0001-01-01T00:00:00Z")),
        Errand("b", Instant.parse("9999-12-31T23:59:59.999999Z"))
      ): store =>
        store
          .backlog(Open.byTime)(noon)
          .map: backlog =>
            assertTrue(
              backlog == Backlog(
                Some(Backlog.Rows(1, Instant.parse("0001-01-01T00:00:00Z"))),
                Some(Backlog.Rows(1, Instant.parse("9999-12-31T23:59:59.999999Z")))
              )
            ),
      test("is counted as it is worked out apart from a store, and as many rows are found"):
        check(errands, Gen.elements(instants*)): (errands, at) =>
          seeded(errands): store =>
            for
              all <- store.backlog(Open.byPriority)(at)
              found <- store.lookup(Open.byPriority)(at, everything)
              counted <- store.count(Open.byPriority)(at)
              filtered <- store.backlog(Open.filtered)((Some(true), Some("sea"), at))
            yield assertTrue(
              all == backlog(errands, at),
              all.due.fold(0L)(_.count) == found.rows.size,
              all.due.fold(0L)(_.count) == counted,
              filtered == backlog(errands.filter(errand => errand.asked && errand.topics.contains("sea")), at)
            )
      @@ TestAspect.samples(20),
      test("is what is worked out apart from a store, page by page, with ties in all that decides"):
        check(errands, Gen.elements(instants*)): (errands, at) =>
          seeded(errands): store =>
            val lookups: List[(Page => Task[Paged[Row]], List[String])] = List(
              (store.lookup(Open.byTime)(at, _), urgent(errands, at)()),
              (store.lookup(Open.byPriority)(at, _), urgent(errands, at)(highest)),
              (store.lookup(Open.askedFirst)(at, _), urgent(errands, at)(askedFirst, lowest)),
              (
                store.lookup(Open.filtered)((Some(true), Some("sea"), at), _),
                urgent(errands.filter(errand => errand.asked && errand.topics.contains("sea")), at)(highest)
              )
            )
            ZIO.foreach(lookups): (lookup, expected) =>
              ZIO.foreach(List(1, 3, 100))(Conformance.walked(lookup, _)).map(_.forall(_ == expected))
          .map(agreed => assertTrue(agreed.forall(identity)))
      @@ TestAspect.samples(20),
      test("is what a scenario finds at the time it gives, also once it is read back from JSON"):
        val (late, urgent, early) =
          (Errand("a", minutes(-5), Some(1)), Errand("b", minutes(-1), Some(2)), Errand("c", minutes(1), Some(3)))
        val open = scenario(Open, "The errands that are due").givenEvents(())(List(late, urgent, early).map(noted(_))*)
        val scenarios = List(
          open.thenFound(Open.byPriority)(noon, List(urgent, late)),
          open.thenFound(Open.byPriority)(minutes(1), List(early, urgent, late)),
          open.thenFound(Open.byPriority)(minutes(-9), Nil),
          open.thenFound(Open.filtered)((None, None, minutes(-5)), List(late)),
          open.thenCounted(Open.byPriority)(noon, 2)
        )
        // The time a scenario gives decides, and not when it runs
        val wrong = open.thenFound(Open.byPriority)(noon, List(early, urgent, late))
        val runner = StoreRunner(model, Conformance.store(database, model))
        val written = scenarios.map(JsonCirce.encoder(Scenario.schema)(_))
        (ZIO.foreach(scenarios)(runner.run) <*> runner.run(wrong)).map: (results, failed) =>
          assertTrue(
            results == scenarios.map(_ => Result.Passed),
            failed != Result.Passed,
            written.map(Scenario.decoder(model).decodeJson) == scenarios.map(Right(_)),
            written.head.hcursor.downField("then").downField("arguments").focus.map(_.noSpaces) ==
              Some("""["2024-01-01T12:00:00Z"]""")
          )
    )
