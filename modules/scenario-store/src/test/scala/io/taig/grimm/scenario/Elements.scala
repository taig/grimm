package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Bounds
import io.taig.grimm.Contains
import io.taig.grimm.ContainsNone
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Path
import io.taig.grimm.Per
import io.taig.grimm.Point
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.StartsWith
import io.taig.grimm.event
import io.taig.grimm.global
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.scenario.Agreement.Slot
import io.taig.grimm.scenario.Agreement.slot
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Convert
import io.taig.otter.Json
import io.taig.otter.JsonCirce
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent.*
import zio.Exit
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Gen
import zio.test.Spec
import zio.test.TestAspect
import zio.test.assertTrue
import zio.test.check
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.time.temporal.ChronoUnit

/** How many of the rows a lookup matches hold each element of a set, and the highest value among them.
  *
  * What a store answers with is compared with what [[Elements.expected]] works out from the rows alone, which shares
  * nothing with a store.
  */
object Elements:
  /** A label that a session has, written as an object. */
  final case class Label(name: String, weight: BigDecimal)

  final case class Session(
      id: String,
      published: Boolean,
      size: Int,
      topics: Set[String],
      labels: Option[Set[Label]] = None,
      title: Option[String] = None,
      rating: Option[BigDecimal] = None,
      full: Option[Boolean] = None,
      changed: Option[Instant] = None,
      words: List[String] = Nil,
      place: Option[Point] = None,
      slot: Option[Slot] = None
  )

  given Metadata[Unit] = metadata(RNil)

  given [A] => Convert[List[A], Set[A]]:
    override def to(list: List[A]): Set[A] = list.toSet
    override def from(set: Set[A]): List[A] = set.toList

  val SessionId = tagType("Session", string)

  /** Typed by otter, since a record of fields of the widened `Json[Instant]` can crash the compiler. */
  val instant = new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant

  val label: Json.Record[Label] = (field("name", string) :* field("weight", bigDecimal)).to[Label]

  val session: Json.Record[Session] =
    (field("id", string) :*
      field("published", boolean) :*
      field("size", int) :*
      field("topics", collection.list(string).to[Set[String]]) :*
      field("labels", collection.list(label).to[Set[Label]]).nullable :*
      field("title", string).nullable :*
      field("rating", bigDecimal).nullable :*
      field("full", boolean).nullable :*
      field("changed", instant).nullable :*
      field("words", collection.list(string)) :*
      field("place", Point.schema).nullable :*
      field("slot", slot).nullable).to[Session]

  val recorded = event("Recorded")(session).tags(event => SessionId.of(event.id))

  private val blank: Session = Session("", published = false, 0, Set.empty)

  val Scheduling = projection("Scheduling", by = SessionId)(blank).on(recorded)((_, event) => event.data)

  object Schedule extends ReadModel(Scheduling, session, version = 1, Inline):
    val perTopic = lookup(session => Equal(session.published, boolean))
      .counted(session => Per(session.topics, string).highest(session.changed, instant))
    val sizes = lookup(_ => EmptyTuple).counted(session => Per(session.topics, string).highest(session.size, int))
    val titles = lookup(_ => EmptyTuple).counted(session => Per(session.topics, string).highest(session.title, string))
    val ratings =
      lookup(_ => EmptyTuple).counted(session => Per(session.topics, string).highest(session.rating, bigDecimal))
    val fullness =
      lookup(_ => EmptyTuple).counted(session => Per(session.topics, string).highest(session.full, boolean))
    val perLabel = lookup(_ => EmptyTuple).counted(session => Per(session.labels, label))
    val about = lookup(session => Contains(session.topics, string)).list

  val Narrowing = projection("Narrowing", by = SessionId)(blank).on(recorded)((_, event) => event.data)

  /** Filters over a session, each of which can be left out. */
  private def narrowing(session: Path[Session, Session]) = (
    Equal(session.published, boolean).optional,
    Range(session.size, int).optional,
    Contains(session.labels, label).optional,
    ContainsNone(session.topics, string).optional,
    StartsWith(session.words, string).optional,
    Overlaps(session.slot)(_.from, _.until).optional
  )

  /** Two lookups of the same filters, one that answers with rows and one that counts them. */
  object Narrowed extends ReadModel(Narrowing, session, version = 1, Inline):
    val rows = lookup(narrowing).list
    val counts = lookup(narrowing).counted(session => Per(session.topics, string))
    val rowsNear = lookup(session => Near(session.place)).list
    val countsNear = lookup(session => Near(session.place)).counted(session => Per(session.topics, string))

  val Latest = projection("Latest", by = global)(blank).on(recorded)((_, event) => event.data)

  /** A read model of one row, which every event is folded into. */
  object Last extends ReadModel(Latest, session, version = 1, Inline):
    val perTopic = lookup(_ => EmptyTuple).counted(session => Per(session.topics, string))

  val model = EventModel("Elements")(
    Events(recorded),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Schedule, Narrowed, Last)
  )

  type Of = Store[Task, model.type]

  /** How many of `sessions` hold each element of what `elements` finds in them, and the highest of what `value` finds
    * in those, by `ordering`: each element looked for in every session on its own.
    */
  def expected[E, V](sessions: List[Session], ordering: Ordering[V])(
      elements: Session => Set[E],
      value: Session => Option[V]
  ): Map[E, (count: Long, highest: Option[V])] =
    sessions
      .flatMap(elements(_).toList)
      .distinct
      .map: element =>
        val holding = sessions.filter(elements(_).contains(element))
        element -> (
          count = holding.size.toLong,
          highest = holding.flatMap(value(_).toList).sorted(using ordering).lastOption
        )
      .toMap

  /** Date-times whose text isn't chronological, of which two only differ below the microsecond, so they tie. */
  private val instants: List[Instant] = List(
    "2024-01-01T10:00:00Z",
    "2024-01-01T10:00:00.000000500Z",
    "2024-01-01T10:00:00.500Z",
    "2024-01-01T10:00:01Z",
    "0001-01-01T00:00:00Z",
    "9999-12-31T23:59:59.999999999Z"
  ).map(Instant.parse)

  /** Texts that sort one way by UTF-16 code unit and another by code point, and two that only differ after the first
    * 128 characters, which is as much of a text as an index holds.
    */
  private val texts: List[String] =
    List("", "a", "B", "ﬁ", "😀", "it's \"quoted\" \\", "long".repeat(50) + "a", "long".repeat(50) + "b")

  /** Numbers whose text sorts otherwise than they do, of which two are the same one. */
  private val ratings: List[BigDecimal] = List("-10", "-9.5", "0", "0.30", "0.3", "9", "10", "1e3").map(BigDecimal(_))

  private val labels: List[Label] = List(Label("a", 1), Label("a", 2), Label("b", BigDecimal("0.5")))

  private val sessions: Gen[Any, List[Session]] =
    Gen
      .listOfBounded(0, 14)(
        for
          published <- Gen.boolean
          size <- Gen.elements(1, 2, 3)
          topics <- Gen.listOfBounded(0, 4)(Gen.elements(texts*))
          labels <- Gen.option(Gen.listOfBounded(0, 3)(Gen.elements(labels*)))
          title <- Gen.option(Gen.elements(texts*))
          rating <- Gen.option(Gen.elements(ratings*))
          full <- Gen.option(Gen.boolean)
          changed <- Gen.option(Gen.elements(instants*))
          words <- Gen.listOfBounded(0, 2)(Gen.elements("scala", "sql", "scale"))
          place <- Gen.option(Gen.elements(Agreement.points*))
          slot <- Gen.option((Gen.elements(Agreement.ends*) <*> Gen.elements(Agreement.ends*)).map(Slot(_, _)))
        yield Session(
          "",
          published,
          size,
          topics.toSet,
          labels.map(_.toSet),
          title,
          rating,
          full,
          changed,
          words,
          place,
          slot
        )
      )
      .map(_.zipWithIndex.map((session, index) => session.copy(id = s"session $index")))

  /** The filters of [[Narrowed]], any of them left out. */
  private val filters: Gen[
    Any,
    (
        Option[Boolean],
        Option[Bounds[Int]],
        Option[Label],
        Option[List[String]],
        Option[List[String]],
        Option[Bounds[Instant]]
    )
  ] =
    for
      published <- Gen.option(Gen.boolean)
      size <- Gen.option(Gen.elements(Bounds.atLeast(2), Bounds.below(3), Bounds.at(1)))
      label <- Gen.option(Gen.elements(labels*))
      without <- Gen.option(Gen.listOfBounded(0, 3)(Gen.elements(texts*)))
      words <- Gen.option(Gen.elements(List("sca"), List("scala", "s"), Nil))
      slot <- Gen.option(Gen.elements(Bounds.atLeast(Agreement.ends(1)), Bounds.below(Agreement.ends(4))))
    yield (published, size, label, without, words, slot)

  /** A date-time after the last one that a store holds. */
  private val late: Instant = Instant.parse("+10000-01-01T00:00:00Z")

  private def time(hour: Int): Instant = Instant.parse(f"2024-01-01T$hour%02d:00:00Z")

  /** The number that `text` writes, told apart from one of more or fewer zeros at its end, unlike a [[BigDecimal]]. */
  final case class Weight(text: String)

  /** A name as it is written, `text`, which is the same as another one that only differs in its case. */
  final case class Name private (folded: String)(val text: String)

  object Name:
    def apply(text: String): Name = new Name(text.toLowerCase)(text)

  /** What is shipped is an `element`, which a store's own statement calls what it counts by as well. */
  final case class Shipment(
      id: String,
      weights: Set[Weight],
      recipients: Set[Name],
      element: String,
      best: BigDecimal,
      routes: Set[Option[List[Int]]] = Set.empty
  )

  /** Models of sets whose elements are written in more than one way, or don't read back. */
  object Written:
    val weight: Json[Weight] =
      given Convert[BigDecimal, Weight]:
        override def to(number: BigDecimal): Weight = Weight(number.toString)
        override def from(weight: Weight): BigDecimal = BigDecimal(weight.text)
      bigDecimal.to[Weight]

    val name: Json[Name] =
      given Convert[String, Name]:
        override def to(text: String): Name = Name(text)
        override def from(name: Name): String = name.text
      string.to[Name]

    /** Written as an array, or as `null` for a shipment that takes no route. */
    val route: Json[Option[List[Int]]] = collection.list(int).nullable

    val ShipmentId = tagType("Shipment", string)

    val shipment: Json.Record[Shipment] =
      (field("id", string) :*
        field("weights", collection.list(weight).to[Set[Weight]]) :*
        field("recipients", collection.list(name).to[Set[Name]]) :*
        field("element", string) :*
        field("best", bigDecimal) :*
        field("routes", collection.list(route).to[Set[Option[List[Int]]]])).to[Shipment]

    val shipped = event("Shipped")(shipment).tags(event => ShipmentId.of(event.id))

    val Shipping = projection("Shipping", by = ShipmentId)(Shipment("", Set.empty, Set.empty, "", 0))
      .on(shipped)((_, event) => event.data)

    object Shipments extends ReadModel(Shipping, shipment, version = 1, Inline):
      val perWeight =
        lookup(_ => EmptyTuple).counted(shipment => Per(shipment.weights, weight).highest(shipment.best, bigDecimal))
      // A read model has a `name` of its own
      val perName = lookup(_ => EmptyTuple)
        .counted(shipment => Per(shipment.recipients, Written.name).highest(shipment.best, bigDecimal))
      val bestElement = lookup(_ => EmptyTuple)
        .counted(shipment => Per(shipment.weights, weight).highest(shipment.element, Roundtrips.unit))
      val perRoute = lookup(_ => EmptyTuple).counted(shipment => Per(shipment.routes, route))
      val weighing = lookup(shipment => Contains(shipment.weights, weight)).list
      val taking = lookup(shipment => Contains(shipment.routes, route)).list

    val model = EventModel("Written")(
      Events(shipped),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModels = Shipments
    )

  /** Models of the event of [[Elements.model]] whose lookups no store serves, or serves only at another version. */
  object Refused:
    object Unorderable extends ReadModel(Scheduling, session, version = 1, Inline):
      val perTopic =
        lookup(_ => EmptyTuple).counted(session => Per(session.topics, string).highest(session.place, Point.schema))

    val unorderable = EventModel("Elements")(
      Events(recorded),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModels = Unorderable
    )

    object Conflicting extends ReadModel(Scheduling, session, version = 1, Inline):
      val perTopic =
        lookup(session => StartsWith(session.topics, string)).counted(session => Per(session.topics, string))

    val conflicting = EventModel("Elements")(
      Events(recorded),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModels = Conflicting
    )

    object ByTopic extends ReadModel(Scheduling, session, version = 1, Inline):
      val counted = lookup(_ => EmptyTuple).counted(session => Per(session.topics, string))

    val byTopic = EventModel("Elements")(
      Events(recorded),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModels = ByTopic
    )

    object ByLabel extends ReadModel(Scheduling, session, version = 1, Inline):
      val counted = lookup(_ => EmptyTuple).counted(session => Per(session.labels, label))

    val byLabel = EventModel("Elements")(
      Events(recorded),
      constraints = EmptyTuple,
      commands = EmptyTuple,
      readModels = ByLabel
    )

    object Changed extends ReadModel(Scheduling, session, version = 1, Inline):
      val changedAt =
        lookup(session => Equal(session.changed, instant)).counted(session => Per(session.topics, string))

    val changedAt =
      EventModel("Elements")(Events(recorded), constraints = EmptyTuple, commands = EmptyTuple, readModels = Changed)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    /** What `answer` finds in a fresh store that holds `sessions`. */
    def seeded[A](sessions: List[Session])(answer: Of => Task[A]): Task[A] =
      Conformance.store(database, model).use(store => store.seed(())(sessions.map(recorded(_))*) *> answer(store))

    suite("Counts by element")(
      test("a lookup counts the rows it matches by each element they hold, with the highest value among those"):
        check(sessions): sessions =>
          seeded(sessions)(store =>
            (store.lookup(Schedule.perTopic)(true), store.lookup(Schedule.perTopic)(false)).tupled
          )
            .map: (published, unpublished) =>
              def among(published: Boolean) =
                expected(sessions.filter(_.published == published), Ordering[Instant])(
                  _.topics,
                  _.changed.map(_.truncatedTo(ChronoUnit.MICROS))
                )
              assertTrue(published == among(true), unpublished == among(false))
      ,
      test("the highest value is the last of a descending order: of texts, numbers and booleans, present or not"):
        check(sessions): sessions =>
          def highestOf[V](ordering: Ordering[V])(value: Session => Option[V]) =
            expected(sessions, ordering)(_.topics, value)
          seeded(sessions): store =>
            for
              sizes <- store.lookup(Schedule.sizes)(())
              titles <- store.lookup(Schedule.titles)(())
              ratings <- store.lookup(Schedule.ratings)(())
              fullness <- store.lookup(Schedule.fullness)(())
            yield assertTrue(
              sizes == highestOf(Ordering[Int])(session => Some(session.size)),
              titles == highestOf(Orderings.text)(_.title),
              ratings == highestOf(Ordering[BigDecimal])(_.rating),
              fullness == highestOf(Ordering[Boolean])(_.full)
            )
      ,
      test("elements that are objects come back as they were written, and a row without a collection counts nowhere"):
        check(sessions): sessions =>
          seeded(sessions)(_.lookup(Schedule.perLabel)(())).map: perLabel =>
            val counts = expected(sessions, Ordering[Int])(_.labels.getOrElse(Set.empty), _ => None)
            assertTrue(perLabel == counts.view.mapValues(_.count).toMap)
      ,
      test("an element is counted as often as a membership filter finds it, and all rows are, whatever they hold"):
        check(sessions): sessions =>
          seeded(sessions): store =>
            for
              perTopic <- store.lookup(Schedule.sizes)(())
              found <- ZIO.foreach(texts)(topic => store.lookup(Schedule.about)(topic).map(topic -> _.size.toLong))
              matched <- store.count(Schedule.sizes)(())
              // Such a lookup has no order of its own, so they come in theirs
              keys <- store.lookupKeys(Schedule.sizes)(())
            yield assertTrue(
              keys == sessions.map(_.id).sorted,
              perTopic.view.mapValues(_.count).toMap == found.filter((_, count) => count > 0).toMap,
              matched == sessions.size.toLong
            )
      ,
      test("the filters narrow the rows down before they are counted, whichever of them are left out"):
        check(sessions, filters, Gen.elements(Agreement.circles*)): (sessions, filters, circle) =>
          def perTopic(rows: List[Lookup.Row[String, Session]]): Map[String, Long] =
            expected(rows.map(_.state), Ordering[Int])(_.topics, _ => None).view.mapValues(_.count).toMap
          seeded(sessions): store =>
            for
              rows <- store.lookup(Narrowed.rows)(filters)
              counts <- store.lookup(Narrowed.counts)(filters)
              near <- store.lookup(Narrowed.rowsNear)(circle)
              countsNear <- store.lookup(Narrowed.countsNear)(circle)
            yield assertTrue(counts == perTopic(rows), countsNear == perTopic(near))
      ,
      test("nothing is counted where no row matches, and the one row of a global read model counts like any other"):
        seeded(Nil): store =>
          for
            empty <- store.lookup(Schedule.perTopic)(true)
            // The row of a global read model is there from the start, with the initial state
            initial <- store.lookup(Last.perTopic)(())
            _ <- store.seed(())(recorded(blank.copy(id = "a", topics = Set("scala", "sql"))))
            unmatched <- store.lookup(Schedule.perTopic)(true)
            last <- store.lookup(Last.perTopic)(())
          yield assertTrue(
            empty.isEmpty,
            initial.isEmpty,
            unmatched.isEmpty,
            last == Map("scala" -> 1L, "sql" -> 1L)
          )
      ,
      test("a row counts once for an element that it holds twice, written with more zeros or in another case"):
        import Written.*
        def shipment(id: String, weights: String*)(recipients: String*)(best: String) =
          shipped(Shipment(id, weights.map(Weight(_)).toSet, recipients.map(Name(_)).toSet, "K", BigDecimal(best)))
        Conformance
          .store(database, Written.model)
          .use: store =>
            for
              _ <- store.seed(())(
                shipment("a", "1.50", "1.5", "2")("Scala")("0.30"),
                shipment("b", "1.500")("scala", "SQL")("0.3"),
                shipment("c", "2.0")("SCALA")("-1")
              )
              perWeight <- store.lookup(Shipments.perWeight)(())
              perName <- store.lookup(Shipments.perName)(())
            yield assertTrue(
              // Every store gives an element in the same one of its forms, and the highest number in its shortest
              perWeight == Map(
                Weight("1.5") -> (count = 2L, highest = Some(BigDecimal("0.3"))),
                Weight("2") -> (count = 2L, highest = Some(BigDecimal("0.3")))
              ),
              perWeight.values.flatMap(_.highest).map(_.toString).toList == List("0.3", "0.3"),
              perName == Map(
                Name("scala") -> (count = 3L, highest = Some(BigDecimal("0.3"))),
                Name("sql") -> (count = 1L, highest = Some(BigDecimal("0.3")))
              ),
              // Of the names that are the same, the one whose text comes first
              perName.keySet.map(_.text) == Set("SCALA", "SQL")
            )
      ,
      test("a state whose value is named as a statement names an element is found and counted by its own elements"):
        import Written.*
        val shipment = Shipment("a", Set(Weight("1")), Set.empty, "K", 0, Set(Some(List(1, 2))))
        Conformance
          .store(database, Written.model)
          .use: store =>
            for
              _ <- store.seed(())(shipped(shipment))
              taking <- store.lookup(Shipments.taking)(Some(List(1, 2)))
              perWeight <- store.lookup(Shipments.perWeight)(())
            yield assertTrue(
              taking.map(_.key) == List("a"),
              perWeight == Map(Weight("1") -> (count = 1L, highest = Some(BigDecimal(0))))
            )
      ,
      test("an element may be an array, or null, which is counted like any other"):
        import Written.*
        def shipment(id: String)(routes: Option[List[Int]]*) =
          shipped(Shipment(id, Set.empty, Set.empty, "K", 0, routes.toSet))
        Conformance
          .store(database, Written.model)
          .use: store =>
            store.seed(())(
              shipment("a")(None, Some(Nil), Some(List(1, 2))),
              shipment("b")(None, Some(List(2, 1))),
              shipment("c")(Some(List(1, 2)))
            ) *> store.lookup(Shipments.perRoute)(())
          .map: perRoute =>
            assertTrue(perRoute == Map(None -> 2L, Some(Nil) -> 1L, Some(List(1, 2)) -> 2L, Some(List(2, 1)) -> 1L))
      ,
      test("a highest value that doesn't read through its schema is a defect that names the lookup"):
        import Written.*
        Conformance
          .store(database, Written.model)
          .use: store =>
            store.seed(())(shipped(Shipment("a", Set(Weight("1")), Set.empty, "furlong", 0))) *>
              store.lookup(Shipments.bestElement)(()).either
          .map: refused =>
            assertTrue(
              refused.left.toOption.collect { case Defect.UndecodableCount(id, lookup, _) => (id, lookup) } ==
                Some((ReadModel.Id("Shipping", 1), "bestElement"))
            )
      ,
      test("an argument that a counted lookup can't compare is refused"):
        Conformance
          .store(database, Refused.changedAt)
          .use(store => store.lookup(Refused.Changed.changedAt)(late).either)
          .map: refused =>
            assertTrue(
              refused.left.toOption.collect { case refused: Defect.Incomparable => refused.lookup } == Some("changedAt")
            )
      ,
      test("a highest value that isn't a scalar refuses to start, and so does a set that another part reads otherwise"):
        database.flatMap: factory =>
          for
            unorderable <- Store[Task](Refused.unorderable, factory).use_.exit
            conflicting <- Store[Task](Refused.conflicting, factory).use_.exit
          yield assertTrue(
            unorderable == Exit.fail(Defect.Unorderable(ReadModel.Id("Scheduling", 1), "perTopic", List("place"))),
            conflicting == Exit.fail(Defect.Conflicting(ReadModel.Id("Scheduling", 1), List("topics")))
          )
      ,
      test("a store with a counted lookup opens again, and counting by something else needs a new version"):
        database.flatMap: factory =>
          for
            _ <- Store[Task](Refused.byTopic, factory).use(_.seed(())(recorded(blank.copy(topics = Set("scala")))))
            again <- Store[Task](Refused.byTopic, factory).use_.exit
            changed <- Store[Task](Refused.byLabel, factory).use_.exit
          yield assertTrue(
            again == Exit.unit,
            changed == Exit.fail(Defect.Unversioned(NonEmptyList.one(ReadModel.Id("Scheduling", 1))))
          )
      ,
      test("a scenario expects the counts, in any order, and still does once it is read back from JSON"):
        val runner = StoreRunner(model, Conformance.store(database, model))
        val history = scenario(Schedule, "Two sessions are about Scala").givenEvents(())(
          recorded(Session("a", published = true, 1, Set("scala", "sql"), changed = Some(time(9)))),
          recorded(Session("b", published = true, 1, Set("scala"), changed = Some(time(10)))),
          recorded(Session("c", published = false, 1, Set("scala"), labels = Some(labels.toSet)))
        )
        val passing = List(
          history.thenFound(Schedule.perTopic)(
            true,
            Map("sql" -> (count = 1L, highest = Some(time(9))), "scala" -> (count = 2L, highest = Some(time(10))))
          ),
          history.thenFound(Schedule.perTopic)(false, Map("scala" -> (count = 1L, highest = None))),
          history.thenFound(Schedule.perLabel)((), labels.map(_ -> 1L).toMap),
          history.thenCounted(Schedule.perTopic)(true, 2)
        )
        val failing = List(
          history.thenFound(Schedule.perLabel)((), Map.empty),
          history.thenFound(Schedule.perTopic)(false, Map("scala" -> (count = 2L, highest = None))),
          history.thenFound(Schedule.perTopic)(false, Map("scala" -> (count = 1L, highest = Some(time(9)))))
        )
        val written = (passing ++ failing).map(JsonCirce.encoder(Scenario.schema)(_))
        for
          passed <- ZIO.foreach(passing)(runner.run)
          failed <- ZIO.foreach(failing)(runner.run)
        yield assertTrue(
          passed == passing.map(_ => Result.Passed),
          failed.forall { case Result.Failed(_, _) => true; case _ => false },
          written.map(Scenario.decoder(model).decodeJson) == (passing ++ failing).map(Right(_)),
          written.lift(1).flatMap(_.hcursor.downField("then").focus).map(_.noSpaces) == Some(
            """{"outcome":"countedPer","lookup":"perTopic","arguments":[false],"counts":[{"element":"scala","count":1}]}"""
          )
        )
      ,
      test(
        "a scenario passes whatever zeros end the numbers in the rows and the elements that it expects in any order"
      ):
        import Written.{model as _, *}
        def shipment(id: String, best: String) =
          Shipment(id, Set(Weight("1")), Set.empty, "K", BigDecimal(best))
        def labelled(weights: String*) = weights.map(weight => Label("a", BigDecimal(weight)))
        val found = scenario(Shipments, "Two shipments weigh the same")
          .givenEvents(())(shipped(shipment("a", "1.5")), shipped(shipment("b", "1.50")))
          .thenFound(Shipments.weighing)(Weight("1"), List(shipment("a", "1.50"), shipment("b", "1.5")))
        val counted = scenario(Schedule, "A session has two labels")
          .givenEvents(())(recorded(blank.copy(id = "a", labels = Some(labelled("1", "1.5").toSet))))
          .thenFound(Schedule.perLabel)((), labelled("1.0", "1.5").map(_ -> 1L).toMap)
        for
          foundResult <- StoreRunner(Written.model, Conformance.store(database, Written.model)).run(found)
          countedResult <- StoreRunner(model, Conformance.store(database, model)).run(counted)
        yield assertTrue(foundResult == Result.Passed, countedResult == Result.Passed)
      ,
      test("a scenario can't expect rows of a lookup that counts them, or counts by an element of one that doesn't"):
        val runner = StoreRunner(model, Conformance.store(database, model))
        def expecting(outcome: Outcome.Read) = runner.run(Scenario.Read("Scheduling", "Mistaken", Nil, outcome))
        for
          rows <- expecting(Outcome.Found("perTopic", List(io.circe.Json.True), Nil))
          counts <- expecting(Outcome.CountedPer("about", List(io.circe.Json.fromString("scala")), Nil))
        yield assertTrue(
          rows == Result.Invalid("The lookup perTopic answers with counts, not with rows"),
          counts == Result.Invalid("The lookup about answers with rows, not with counts")
        )
    ) @@ TestAspect.samples(20)
