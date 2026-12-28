package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Circle
import io.taig.grimm.Contains
import io.taig.grimm.ContainsNone
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Near
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.ReadModel
import io.taig.grimm.StartsWith
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.JsonCirce
import io.taig.otter.component.JsonComponent.*
import zio.Exit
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

/** Rows found by the elements that they don't hold, as every store finds them, beside every other part (ADR 0061). What
  * [[Memberships]] says of elements of every type holds here as well.
  */
object Exclusions:
  /** A stop, with the `lines` that serve it, and the `zones` it is in and its `place`, unless they aren't known. */
  final case class Stop(
      id: String,
      lines: List[String] = Nil,
      zones: Option[List[String]] = None,
      place: Option[Point] = None,
      name: Option[String] = None,
      platforms: Int = 1
  )

  given Metadata[Unit] = metadata(RNil)

  val Id = tagType("Stop", string)

  val stop: Json.Record[Stop] =
    (field("id", string) :*
      field("lines", collection.list(string)) :*
      field("zones", collection.list(string)).nullable :*
      field("place", Point.schema).nullable :*
      field("name", string).nullable :*
      field("platforms", int)).to[Stop]

  val built = event("Built")(stop).tags(event => Id.of(event.id))

  val Serving = projection("Serving", by = Id)(Stop("")).on(built)((_, event) => event.data)

  val Served = readModel(Serving, stop, version = 1, Inline)
    .lookup("notServedBy")(state => ContainsNone(state.lines, string))
    .list
    .lookup("outside")(state => ContainsNone(state.zones, string))
    .list
    .lookup("outsideIfAsked")(state => ContainsNone(state.zones, string).optional)
    .list
    .lookup("theOther")(state => ContainsNone(state.lines, string))
    .single
    .lookup("near")(state => Near(state.place))
    .list
    .lookup("nearOthers")(state => (Near(state.place), ContainsNone(state.lines, string)))
    .paged
    .lookup("byName")(state => (ContainsNone(state.lines, string), Ascending(state.name, string)))
    .paged
    // Reads one path twice, by an element it holds and by those it doesn't
    .lookup("servedOnlyBy")(state => (Contains(state.lines, string), ContainsNone(state.lines, string)))
    .list
    .lookup("filtered")(state =>
      (
        Equal(state.platforms, int),
        ContainsNone(state.lines, string),
        ContainsNone(state.zones, string).optional,
        Descending(state.name, string)
      )
    )
    .paged

  val build = command[Stop]("Build").emits(built).decide((input, _, _, _) => Right(Accept(List(built(input)), ())))

  val model =
    EventModel("Exclusions")(Events(built), constraints = EmptyTuple, commands = build, readModels = Served)

  /** Reads one path by the beginnings of its texts and by the elements it doesn't hold. */
  val conflicting = EventModel("Exclusions")(
    Events(built),
    constraints = EmptyTuple,
    commands = build,
    readModels = readModel(Serving, stop, version = 1, Inline)
      .lookup("beginning")(state => StartsWith(state.lines, string))
      .list
      .lookup("holdingNone")(state => ContainsNone(state.lines, string))
      .list
  )

  type Row = Lookup.Row[String, Stop]

  private val lines: List[String] = List("red", "blue", "green", "")

  private val stops: Gen[Any, List[Stop]] =
    val stop =
      for
        lines <- Gen.listOfBounded(0, 4)(Gen.elements(lines*))
        zones <- Gen.option(Gen.listOfBounded(0, 2)(Gen.elements("a", "b")))
        place <- Gen.option(Gen.elements(Agreement.points*))
        name <- Gen.option(Gen.elements("east", "north", "west"))
        platforms <- Gen.elements(1, 2)
      yield Stop("", lines, zones, place, name, platforms)
    Gen.listOfBounded(0, 12)(stop).map(_.zipWithIndex.map((stop, index) => stop.copy(id = f"stop $index%02d")))

  /** Whether `held` has none of `elements`, worked out without a store. */
  private def none(held: List[String], elements: List[String]): Boolean = held.toSet.intersect(elements.toSet).isEmpty

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Store[Task, model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, model).use(body))

    def seed(store: Store[Task, model.type])(stops: Stop*): Task[Unit] = store.seed(())(stops.map(built(_))*).unit

    def keys(rows: List[Row]): List[String] = rows.map(_.key)

    /** The rows of each page of a paged lookup, `size` at a time, each page past the cursor of the one before. */
    def pages(size: Int)(lookup: Page => Task[Paged[Row]]): Task[List[List[String]]] =
      def from(after: Option[Cursor]): Task[List[List[String]]] =
        lookup(Page(size, after)).flatMap: page =>
          page.next.fold(ZIO.succeed(Nil))(next => from(Cursor.parse(next.print))).map(keys(page.rows) :: _)
      from(after = None)

    suite("Rows found by the elements they don't hold")(
      on("a row matches if its collection holds none of the given elements"): store =>
        for
          _ <- seed(store)(
            Stop("airport", List("express")),
            Stop("harbor", List("red", "ferry")),
            Stop("market", List("red", "blue")),
            Stop("depot", Nil)
          )
          one <- store.lookup(Served.notServedBy)(List("red"))
          several <- store.lookup(Served.notServedBy)(List("blue", "express"))
          absent <- store.lookup(Served.notServedBy)(List("green"))
          repeated <- store.lookup(Served.notServedBy)(List("red", "red"))
        yield assertTrue(
          keys(one) == List("airport", "depot"),
          keys(several) == List("depot", "harbor"),
          keys(absent) == List("airport", "depot", "harbor", "market"),
          repeated == one
        ),
      on("a row without the collection holds none of any elements, as one whose collection is empty"): store =>
        for
          _ <- seed(store)(
            Stop("unknown", zones = None),
            Stop("nowhere", zones = Some(Nil)),
            Stop("inner", zones = Some(List("a"))),
            Stop("border", zones = Some(List("a", "b")))
          )
          outer <- store.lookup(Served.outside)(List("b"))
          nowhere <- store.lookup(Served.outside)(List("a", "b"))
        yield assertTrue(
          keys(outer) == List("inner", "nowhere", "unknown"),
          keys(nowhere) == List("nowhere", "unknown")
        ),
      on("an argument without an element narrows nothing, as if the filter were left out"): store =>
        for
          _ <- seed(store)(Stop("unknown", zones = None), Stop("inner", zones = Some(List("a"))))
          nothing <- store.lookup(Served.outside)(Nil)
          omitted <- store.lookup(Served.outsideIfAsked)(None)
          empty <- store.lookup(Served.outsideIfAsked)(Some(Nil))
          asked <- store.lookup(Served.outsideIfAsked)(Some(List("a")))
        yield assertTrue(
          keys(nothing) == List("inner", "unknown"),
          omitted == nothing,
          empty == nothing,
          keys(asked) == List("unknown")
        ),
      on("the rows nearest to a point come in full pages, although some near it are left out"): store =>
        for
          _ <- seed(store)(
            Stop("here", List("red", "blue"), place = Some(Point(0, 0))),
            Stop("first", List("red"), place = Some(Point(0, 1))),
            Stop("second", List("green"), place = Some(Point(0, 2))),
            Stop("third", List("blue", "green"), place = Some(Point(0, 3))),
            Stop("fourth", Nil, place = Some(Point(0, 4))),
            Stop("fifth", List("green"), place = Some(Point(0, 5))),
            Stop("nowhere", List("green"))
          )
          found <- pages(size = 2)(
            store.lookup(Served.nearOthers)((Circle(Point(0, 0), meters = 1_000_000), List("red", "blue")), _)
          )
        yield assertTrue(found == List(List("second", "fourth"), List("fifth"))),
      on("a single lookup answers with the one row that holds none, and more than one are a defect"): store =>
        for
          _ <- seed(store)(Stop("a", List("red")), Stop("b", List("blue")), Stop("c", List("red", "blue")))
          one <- store.lookup(Served.theOther)(List("red"))
          none <- store.lookup(Served.theOther)(List("red", "blue"))
          several <- store.lookup(Served.theOther)(List("green")).exit
        yield assertTrue(
          one.map(_.key) == Some("b"),
          none.isEmpty,
          several == Exit.fail(Defect.Ambiguous(ReadModel.Id("Serving", 1), "theOther"))
        ),
      test("for random rows, a lookup leaves out those that hold an element, beside other parts, in order and counted"):
        val elements = Gen.listOfBounded(0, 3)(Gen.elements(("absent" :: lines)*))
        val generated = stops <*> elements <*> elements <*> Gen.elements(Agreement.circles*) <*> Gen.elements(1, 2, 3)
        check(generated): (stops, without, others, circle, size) =>
          val notServed = stops.filter(stop => none(stop.lines, without))
          val outside = stops.filter(stop => none(stop.zones.toList.flatten, List("b")))
          // Rows without a name come last, and the key decides in the direction of the ordering
          def named(stops: List[Stop])(ordering: Ordering[String]): List[String] =
            val (present, absent) = stops.partition(_.name.isDefined)
            present
              .map(stop => (stop.name.mkString, stop.id))
              .sorted(using Ordering.Tuple2(using ordering, ordering))
              .map(_._2) ++
              absent.map(_.id).sorted(using ordering)
          Conformance
            .store(database, model)
            .use: store =>
              for
                _ <- seed(store)(stops*)
                rows <- store.lookup(Served.notServedBy)(without)
                counted <- store.count(Served.notServedBy)(without)
                rowsOutside <- store.lookup(Served.outside)(List("b"))
                countedOutside <- store.count(Served.outside)(List("b"))
                near <- store.lookup(Served.near)(circle)
                nearOthers <- pages(size)(store.lookup(Served.nearOthers)((circle, without), _))
                byName <- pages(size)(store.lookup(Served.byName)(without, _))
                servedOnlyBy <- store.lookup(Served.servedOnlyBy)(("red", others))
                filtered <- pages(size)(store.lookup(Served.filtered)((1, without, Some(List("b"))), _))
                countedFiltered <- store.count(Served.filtered)((1, without, Some(List("b"))))
              yield
                val expected = notServed.filter(stop => stop.platforms == 1 && outside.contains(stop))
                assertTrue(
                  keys(rows) == notServed.map(_.id),
                  counted == notServed.size.toLong,
                  keys(rowsOutside) == outside.map(_.id),
                  countedOutside == outside.size.toLong,
                  nearOthers.flatten == near.filter(row => none(row.state.lines, without)).map(_.key),
                  // Only the last page may have room left
                  nearOthers.dropRight(1).forall(_.sizeIs == size),
                  byName.flatten == named(notServed)(Ordering.String),
                  keys(servedOnlyBy) ==
                    stops.filter(stop => stop.lines.contains("red") && none(stop.lines, others)).map(_.id),
                  filtered.flatten == named(expected)(Ordering.String.reverse),
                  countedFiltered == expected.size.toLong
                )
      @@ TestAspect.samples(40),
      on("an argument of tens of thousands of elements is answered, whether a row holds one of them or not"): store =>
        val many = List.tabulate(30000)(index => s"line $index")
        for
          _ <- seed(store)(Stop("last", many.takeRight(1)), Stop("other", List("red")), Stop("most", many.drop(20000)))
          rows <- store.lookup(Served.notServedBy)(many)
        yield assertTrue(keys(rows) == List("other"))
      ,
      on("an element that no store holds is refused, wherever it is in the argument"): store =>
        ZIO
          .foreach(Refusals.texts): (text, held) =>
            val refused = Exit.fail(
              Defect.Incomparable(Served.id, "notServedBy", s"it holds $held, which no store holds")
            )
            (store.lookup(Served.notServedBy)(List("red", text)).exit <*>
              store.count(Served.notServedBy)(List("red", text)).exit)
              .map((found, counted) => found == refused && counted == refused)
          .map(refused => assertTrue(refused.nonEmpty, refused.forall(identity))),
      test(
        "a read model that reads one path by the beginnings of its texts and by what it doesn't hold refuses to start"
      ):
        database.flatMap: factory =>
          Store[Task](conflicting, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Conflicting(ReadModel.Id("Serving", 1), List("lines"))))
      ,
      test("a scenario leaves rows out, and still does once it is read back from JSON"):
        val here = Stop("here", List("red"), place = Some(Point(0, 0)))
        val near = Stop("near", List("blue"), place = Some(Point(0, 1)))
        val runner = StoreRunner(model, Conformance.store(database, model))
        val leaving = scenario(Served, "The stops near this one that its line doesn't serve")
          .givenEvents(())(built(here), built(near))
        val arguments = (Circle(Point(0, 0), meters = 1_000_000), List("red"))
        val scenarios = List(
          leaving.thenFound(Served.nearOthers)(arguments, List(near)),
          leaving.thenCounted(Served.nearOthers)(arguments, 1)
        )
        val written = scenarios.map(JsonCirce.encoder(Scenario.schema)(_))
        ZIO
          .foreach(scenarios)(runner.run)
          .map: results =>
            assertTrue(
              results == List(Result.Passed, Result.Passed),
              written.map(Scenario.decoder(model).decodeJson) == scenarios.map(Right(_)),
              written.map(_.hcursor.downField("then").downField("arguments").downN(1).focus.map(_.noSpaces)) ==
                List.fill(2)(Some("""["red"]"""))
            )
    )
