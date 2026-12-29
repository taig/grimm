package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Bounds
import io.taig.grimm.Circle
import io.taig.grimm.Contains
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.Range
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Agreement.Slot
import io.taig.grimm.scenario.Agreement.instant
import io.taig.grimm.scenario.Agreement.slot
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.JsonCirce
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

/** A lookup whose filter is left out answers like one declared without it, whichever filters are left out and however
  * the lookup answers.
  */
object Omissions:
  /** A talk, with no room, start, place or slot until it is given one. A topic may be unnamed. */
  final case class Talk(
      id: String,
      room: Option[String],
      size: Int,
      topics: List[Option[String]],
      start: Option[Instant] = None,
      place: Option[Point] = None,
      slot: Option[Slot] = None
  )

  given Metadata[Unit] = metadata(RNil)

  val Id = tagType("Talk", string)

  val topic: Json[Option[String]] = string.nullable

  val talk: Json.Record[Talk] =
    (field("id", string) :*
      field("room", string).nullable :*
      field("size", int) :*
      field("topics", collection.list(topic)) :*
      field("start", instant).nullable :*
      field("place", Point.schema).nullable :*
      field("slot", slot).nullable).to[Talk]

  val planned = event("Planned")(talk).tags(event => Id.of(event.id))

  private val unplanned: Talk = Talk("", None, 0, Nil)

  val Planning = projection("Planning", by = Id)(unplanned).on(planned)((_, event) => event.data)

  /** Each filter that can be left out in a lookup of its own, and all of them in one that a caller may leave any out
    * of.
    */
  val Planned = readModel(Planning, talk, version = 1, Inline)
    .lookup("everything")(_ => EmptyTuple)
    .list
    .lookup("inRoom")(state => Equal(state.room, string))
    .list
    .lookup("startWithin")(state => Range(state.start, instant))
    .list
    .lookup("about")(state => Contains(state.topics, topic))
    .list
    .lookup("during")(state => Overlaps(state.slot)(_.from, _.until))
    .list
    .lookup("filtered")(state =>
      (
        Equal(state.room, string).optional,
        Range(state.start, instant).optional,
        Contains(state.topics, topic).optional,
        Overlaps(state.slot)(_.from, _.until).optional
      )
    )
    .list

  val Paging = projection("Paging", by = Id)(unplanned).on(planned)((_, event) => event.data)

  /** Lookups by some filters, each declared once per combination of them, and once with all of them for a caller to
    * leave out.
    */
  val Pages = readModel(Paging, talk, version = 1, Inline)
    .lookup("every")(state => Ascending(state.start, instant))
    .paged
    .lookup("sized")(state => (Equal(state.size, int), Ascending(state.start, instant)))
    .paged
    .lookup("about")(state => (Contains(state.topics, topic), Ascending(state.start, instant)))
    .paged
    .lookup("sizedAbout")(state =>
      (Equal(state.size, int), Contains(state.topics, topic), Ascending(state.start, instant))
    )
    .paged
    .lookup("filtered")(state =>
      (Equal(state.size, int).optional, Contains(state.topics, topic).optional, Ascending(state.start, instant))
    )
    .paged
    .lookup("near")(state => Near(state.place))
    .paged
    .lookup("sizedNear")(state => (Equal(state.size, int), Near(state.place)))
    .paged
    .lookup("filteredNear")(state => (Equal(state.size, int).optional, Near(state.place)))
    .paged
    .lookup("largest")(state => (Descending(state.size, int), Ascending(state.start, instant)))
    .paged
    .lookup("filteredLargest")(state =>
      (Equal(state.size, int).optional, Descending(state.size, int), Ascending(state.start, instant))
    )
    .paged

  val Choosing = projection("Choosing", by = Id)(unplanned).on(planned)((_, event) => event.data)

  /** As [[Pages]], answered by one row. */
  val Choices = readModel(Choosing, talk, version = 1, Inline)
    .lookup("only")(_ => EmptyTuple)
    .single
    .lookup("onlyInRoom")(state => Equal(state.room, string))
    .single
    .lookup("onlySized")(state => Equal(state.size, int))
    .single
    .lookup("onlySizedInRoom")(state => (Equal(state.room, string), Equal(state.size, int)))
    .single
    .lookup("filtered")(state => (Equal(state.room, string).optional, Equal(state.size, int).optional))
    .single

  val plan = command[Talk]("Plan")
    .emits(planned)
    .decide((input, _, _, _) => Right(Accept(List(planned(input)), ())))

  val model = EventModel("Omissions")(
    Events(planned),
    constraints = EmptyTuple,
    commands = plan,
    readModels = (Planned, Pages, Choices)
  )

  /** A read model whose filters all need their arguments. */
  private val required = EventModel("Omissions")(
    Events(planned),
    constraints = EmptyTuple,
    commands = plan,
    readModels = readModel(Planning, talk, version = 1, Inline)
      .lookup("filtered")(state =>
        (
          Equal(state.room, string),
          Range(state.size, int),
          Contains(state.topics, topic),
          Overlaps(state.slot)(_.from, _.until),
          Ascending(state.start, instant)
        )
      )
      .list
  )

  private val Relaxed = readModel(Planning, talk, version = 1, Inline)
    .lookup("filtered")(state =>
      (
        Equal(state.room, string).optional,
        Range(state.size, int).optional,
        Contains(state.topics, topic).optional,
        Overlaps(state.slot)(_.from, _.until).optional,
        Ascending(state.start, instant)
      )
    )
    .list

  /** [[required]] with filters that can be left out, at the same version. */
  private val relaxed =
    EventModel("Omissions")(Events(planned), constraints = EmptyTuple, commands = plan, readModels = Relaxed)

  type Row = Lookup.Row[String, Talk]

  /** An argument for every filter, whether it is left out or not. */
  final case class Arguments(
      room: String,
      size: Int,
      start: Bounds[Instant],
      topic: Option[String],
      slot: Bounds[Instant],
      near: Circle
  )

  private val rooms: List[String] = List("hall", "attic")

  private val topics: List[Option[String]] = List(Some("scala"), Some("sql"), None)

  private val talks: Gen[Any, Talk] =
    for
      id <- Gen.elements("a", "b", "c", "d", "e", "f", "g", "h")
      room <- Gen.option(Gen.elements(rooms*))
      size <- Gen.elements(1, 2)
      topics <- Gen.listOfBounded(0, 2)(Gen.elements(topics*))
      start <- Gen.option(Gen.elements(Agreement.instants*))
      place <- Gen.option(Gen.elements(Agreement.points*))
      slot <- Gen.option((Gen.elements(Agreement.ends*) <*> Gen.elements(Agreement.ends*)).map(Slot(_, _)))
    yield Talk(id, room, size, topics, start, place, slot)

  private def bounds(instants: List[Instant]): Gen[Any, Bounds[Instant]] =
    (Gen.elements(instants*) <*> Gen.elements(instants*)).flatMap: (lower, upper) =>
      Gen.elements(Bounds(), Bounds.atLeast(lower), Bounds.below(upper), Bounds.between(lower, upper))

  private val arguments: Gen[Any, Arguments] =
    for
      room <- Gen.elements(("nowhere" :: rooms)*)
      size <- Gen.elements(1, 2, 3)
      start <- bounds(Agreement.instants)
      topic <- Gen.elements(topics*)
      slot <- bounds(Agreement.ends)
      near <- Gen.elements(Agreement.circles*)
    yield Arguments(room, size, start, topic, slot, near)

  /** Every page of `lookup`'s answer, `size` rows at a time, following each page's cursor as it reads back. */
  private def pages(size: Int)(lookup: Page => Task[Paged[Row]]): Task[List[Paged[Row]]] =
    def from(after: Option[Cursor]): Task[List[Paged[Row]]] = lookup(Page(size, after)).flatMap: page =>
      page.next.fold(ZIO.succeed(List(page)))(next => from(Cursor.parse(next.print)).map(page :: _))
    from(after = None)

  /** `lookup`'s one row, or none if it is ambiguous. */
  private def unambiguous(lookup: Task[Option[Row]]): Task[Option[Option[Row]]] =
    lookup.map(Some(_)).catchSome { case Defect.Ambiguous(_, _) => ZIO.none }

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    /** Whether `answer` holds in a store of generated rows, for generated arguments. */
    def always(answer: (Store[Task, model.type], Arguments) => Task[TestResult]): Task[TestResult] =
      check(Gen.listOfBounded(0, 12)(talks), arguments): (rows, arguments) =>
        Conformance
          .store(database, model)
          .use(store => ZIO.foreachDiscard(rows)(row => store.seed(())(planned(row))) *> answer(store, arguments))

    suite("Filters left out")(
      test("a filter left out narrows nothing, so rows without a value at its path are found as well"):
        def time(at: String): Instant = Instant.parse(s"2024-01-01T$at:00Z")
        val morning = Slot(time("09:00"), time("10:00"))
        def keys(rows: List[Row]): List[String] = rows.map(_.key)
        Conformance
          .store(database, model)
          .use: store =>
            for
              _ <- store.seed(())(
                planned(Talk("a", Some("hall"), 1, List(Some("scala")), Some(time("09:00")), slot = Some(morning))),
                planned(Talk("b", Some("hall"), 1, List(None))),
                planned(Talk("c", None, 1, Nil, Some(time("12:00"))))
              )
              everything <- store.lookup(Planned.filtered)((None, None, None, None))
              hall <- store.lookup(Planned.filtered)((Some("hall"), None, None, None))
              started <- store.lookup(Planned.filtered)((None, Some(Bounds()), None, None))
              scala <- store.lookup(Planned.filtered)((None, None, Some(Some("scala")), None))
              // An argument that is written as `null` isn't a filter left out
              unnamed <- store.lookup(Planned.filtered)((None, None, Some(None), None))
              slotted <- store.lookup(Planned.filtered)((None, None, None, Some(Bounds())))
              both <- store.lookup(Planned.filtered)((Some("hall"), Some(Bounds.atLeast(time("09:00"))), None, None))
            yield assertTrue(
              keys(everything) == List("a", "b", "c"),
              keys(hall) == List("a", "b"),
              keys(started) == List("a", "c"),
              keys(scala) == List("a"),
              keys(unnamed) == List("b"),
              keys(slotted) == List("a"),
              keys(both) == List("a")
            )
      ,
      test(
        "whichever filters are left out, the rows are those that the others find, each declared on its own, and as many are counted"
      ):
        always: (store, arguments) =>
          for
            everything <- store.lookup(Planned.everything)(())
            inRoom <- store.lookup(Planned.inRoom)(arguments.room)
            started <- store.lookup(Planned.startWithin)(arguments.start)
            about <- store.lookup(Planned.about)(arguments.topic)
            during <- store.lookup(Planned.during)(arguments.slot)
            choice = List(true, false)
            combinations = (choice, choice, choice, choice).tupled.map: (room, start, topic, slot) =>
              val others = List(room -> inRoom, start -> started, topic -> about, slot -> during)
                .collect { case (true, found) => found }
              val chosen = (
                Option.when(room)(arguments.room),
                Option.when(start)(arguments.start),
                Option.when(topic)(arguments.topic),
                Option.when(slot)(arguments.slot)
              )
              (chosen, everything.filter(row => others.forall(_.contains(row))))
            compared <- ZIO.foreach(combinations): (chosen, expected) =>
              (store.lookup(Planned.filtered)(chosen) <*> store.count(Planned.filtered)(chosen))
                .map((found, counted) => (found = found, counted = counted, expected = expected))
            // Each leaves out others, and all of them are counted together
            together <- store.countAll(Planned.filtered)(combinations.map((chosen, _) => chosen))
          yield assertTrue(
            together == combinations.map((chosen, expected) => chosen -> expected.size.toLong).toMap,
            compared.size == 16,
            compared.forall(answer => answer.found == answer.expected),
            compared.forall(answer => answer.counted == answer.expected.size.toLong)
          )
      ,
      test("a paged lookup answers with the pages, and their cursors, of one declared without what is left out"):
        always: (store, arguments) =>
          val Arguments(_, size, _, topic, _, near) = arguments
          val pairs: List[(Page => Task[Paged[Row]], Page => Task[Paged[Row]])] = List(
            (store.lookup(Pages.filtered)((None, None), _), store.lookup(Pages.every)((), _)),
            (store.lookup(Pages.filtered)((Some(size), None), _), store.lookup(Pages.sized)(size, _)),
            (store.lookup(Pages.filtered)((None, Some(topic)), _), store.lookup(Pages.about)(topic, _)),
            (
              store.lookup(Pages.filtered)((Some(size), Some(topic)), _),
              store.lookup(Pages.sizedAbout)((size, topic), _)
            ),
            (store.lookup(Pages.filteredNear)((None, near), _), store.lookup(Pages.near)(near, _)),
            (store.lookup(Pages.filteredNear)((Some(size), near), _), store.lookup(Pages.sizedNear)((size, near), _)),
            // Of the rows of one size, the order by size decides nothing
            (store.lookup(Pages.filteredLargest)(None, _), store.lookup(Pages.largest)((), _))
          )
          ZIO
            .foreach((List(1, 3), pairs).tupled):
              case (pageSize, (omitting, declared)) => pages(pageSize)(omitting) <*> pages(pageSize)(declared)
            .map(compared => assertTrue(compared.forall((found, expected) => found == expected)))
      ,
      test("a single lookup answers as one declared without what is left out, ambiguous where that is"):
        always: (store, arguments) =>
          val Arguments(room, size, _, _, _, _) = arguments
          val pairs = List(
            store.lookup(Choices.filtered)((None, None)) -> store.lookup(Choices.only)(()),
            store.lookup(Choices.filtered)((Some(room), None)) -> store.lookup(Choices.onlyInRoom)(room),
            store.lookup(Choices.filtered)((None, Some(size))) -> store.lookup(Choices.onlySized)(size),
            store.lookup(Choices.filtered)((Some(room), Some(size))) ->
              store.lookup(Choices.onlySizedInRoom)((room, size))
          )
          ZIO
            .foreach(pairs)((omitting, declared) => unambiguous(omitting) <*> unambiguous(declared))
            .map(compared => assertTrue(compared.forall((found, expected) => found == expected)))
      ,
      test("a filter can be left out from one deploy to the next, without a new version of its read model"):
        val rows = List(
          Talk("a", Some("hall"), 1, List(Some("scala")), Some(Instant.parse("2024-01-01T10:00:00Z"))),
          Talk("b", None, 1, Nil, Some(Instant.parse("2024-01-01T09:00:00Z")))
        )
        database.flatMap: factory =>
          for
            _ <- Store[Task](required, factory).use(_.seed(())(rows.map(planned(_))*))
            found <- Store[Task](relaxed, factory).use(_.lookup(Relaxed.filtered)((None, None, None, None)))
          yield assertTrue(
            Store.readModels(relaxed).map(_.fingerprint) == Store.readModels(required).map(_.fingerprint),
            found.map(_.key) == List("b", "a")
          )
      ,
      test("a scenario leaves a filter out, and still does once it is read back from JSON"):
        val inHall = Talk("a", Some("hall"), 1, List(None))
        val anywhere = Talk("b", None, 1, Nil)
        val runner = StoreRunner(model, Conformance.store(database, model))
        val scenarios = List(
          scenario(Planned, "Every talk is found")
            .givenEvents(())(planned(inHall), planned(anywhere))
            .thenFound(Planned.filtered)((None, None, None, None), List(inHall, anywhere)),
          scenario(Planned, "The talks in the hall with an unnamed topic are found")
            .givenEvents(())(planned(inHall), planned(anywhere))
            .thenFound(Planned.filtered)((Some("hall"), None, Some(None), None), List(inHall)),
          scenario(Planned, "The talks in the hall are counted")
            .givenEvents(())(planned(inHall), planned(anywhere))
            .thenCounted(Planned.filtered)((Some("hall"), None, Some(None), None), 1)
        )
        val written = scenarios.map(JsonCirce.encoder(Scenario.schema)(_))
        val needed = Scenario.Read(
          "Planning",
          "A filter that can't be left out",
          Nil,
          Outcome.Found("inRoom", List(io.circe.Json.Null), Nil)
        )
        for
          results <- ZIO.foreach(scenarios)(runner.run)
          refused <- runner.run(needed)
        yield assertTrue(
          results == List(Result.Passed, Result.Passed, Result.Passed),
          written.map(Scenario.decoder(model).decodeJson) == scenarios.map(Right(_)),
          // The one that finds rows and the one that counts them
          written.drop(1).map(_.hcursor.downField("then").downField("arguments").focus.map(_.noSpaces)) ==
            List.fill(2)(Some("""[{"value":"hall"},null,{"value":null},null]""")),
          refused match
            case Result.Invalid(reason) => reason.startsWith("Can't decode the argument of inRoom")
            case _                      => false
        )
    ) @@ TestAspect.samples(20)
