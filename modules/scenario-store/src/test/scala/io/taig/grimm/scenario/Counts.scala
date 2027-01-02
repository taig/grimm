package io.taig.grimm.scenario

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Bounds
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Lookup
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.ReadModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.otter.JsonCirce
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

/** What a store says of the rows a lookup matches without reading them: how many there are and their keys, both as of
  * the rows it finds with the same arguments, whatever it answers with.
  */
object Counts:
  import Agreement.Awaited
  import Agreement.Found
  import Agreement.Labelled
  import Agreement.Labels
  import Agreement.Placed
  import Agreement.Remaining
  import Agreement.Sorted

  /** A lookup, by its name, with one argument: the keys of the rows it finds with it, how many it counts, how many it
    * counts when asked for several arguments together, and the keys it answers with alone.
    */
  private type Compared = (
      lookup: String,
      found: Task[List[String]],
      counted: Task[Long],
      together: Task[Option[Long]],
      keys: Task[List[String]]
  )

  /** Lookups of every kind and of every answer, with arguments that the generated rows hold and ones they don't. */
  private def compared(store: Agreement.Of): List[Compared] =
    def every[N <: String, A](lookup: Lookup[N, String, Labels, A, List])(arguments: List[A])(using
        Store.Looks[Agreement.model.type, N, Labels, String]
    ): List[Compared] =
      arguments.map: argument =>
        (
          lookup.name,
          store.lookup(lookup)(argument).map(_.map(_.key)),
          store.count(lookup)(argument),
          store.countAll(lookup)(arguments).map(_.get(argument)),
          store.lookupKeys(lookup)(argument)
        )

    def paged[N <: String, S, A](lookup: Lookup[N, String, S, A, Paged])(arguments: List[A])(using
        Store.Looks[Agreement.model.type, N, S, String]
    ): List[Compared] =
      arguments.map: argument =>
        val page = store.lookup(lookup)(argument, Page(size = Int.MaxValue))
        (
          lookup.name,
          page.map(_.rows.map(_.key)),
          store.count(lookup)(argument),
          store.countAll(lookup)(arguments).map(_.get(argument)),
          store.lookupKeys(lookup)(argument)
        )

    val texts = "absent" :: Agreement.texts
    val sizes = Agreement.sizes
    val both = (texts, sizes).tupled
    val spans = Agreement.bounds(List(Agreement.ends(1), Agreement.ends(4)))
    val circles = Agreement.circles.filter(_.meters > 0)

    // A single lookup of the same filters as `byBoth`, which finds every row that this one matches
    val single: List[Compared] = both.map: argument =>
      (
        "theOne",
        store.lookup(Labelled.byBoth)(argument).map(_.map(_.key)),
        store.count(Labelled.theOne)(argument),
        store.countAll(Labelled.theOne)(both).map(_.get(argument)),
        store.lookupKeys(Labelled.theOne)(argument)
      )

    single ++
      every(Labelled.byLabel)(texts) ++
      every(Labelled.sized)(Agreement.bounds(List(0, 1))) ++
      every(Labelled.labelWithin)(Agreement.bounds(List("a", "😀"))) ++
      every(Labelled.tagged)(texts) ++
      every(Labelled.grouped)(List(Nil, List("a"), List("a", "b"))) ++
      every(Labelled.startsAt)(Agreement.instants) ++
      every(Labelled.startWithin)(Agreement.bounds(List(Agreement.instants(3), Agreement.instants(7)))) ++
      every(Placed.nearby)(Agreement.circles) ++
      every(Placed.during)(spans) ++
      every(Found.beginning)(Agreement.beginnings) ++
      every(Remaining.untagged)(Agreement.withouts) ++
      paged(Labelled.everyone)(List(())) ++
      paged(Labelled.labelAscending)(List(())) ++
      paged(Labelled.labelDescending)(List(())) ++
      paged(Labelled.flaggedDescending)(texts) ++
      paged(Labelled.sizedByStart)(Agreement.bounds(List(1))) ++
      paged(Placed.nearbySized)(circles.tupleLeft(1)) ++
      paged(Placed.duringByStart)(spans.tupleLeft(1)) ++
      paged(Sorted.labelByStart)(List(())) ++
      paged(Found.beginningSized)(Agreement.beginnings.tupleLeft(1)) ++
      paged(Remaining.untaggedSized)(Agreement.withouts.tupleLeft(1)) ++
      paged(Remaining.untaggedNearby)(Agreement.withouts.tupleLeft(circles.last)) ++
      paged(Awaited.byTime)(Agreement.instants) ++
      paged(Awaited.byLabel)(Agreement.instants) ++
      paged(Awaited.sized)(Agreement.instants.map((Bounds.atLeast(1), Some("a"), _)))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    import Visitors.*
    def on(name: String)(body: Store[Task, Visitors.model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, Visitors.model).use(body))

    val runner = StoreRunner(Visitors.model, Conformance.store(database, Visitors.model))

    /** How many members were last at each of `shelves`, asked for again and again while one of them goes from the front
      * to the back and returns, until the answers are of `moments` different moments. Counts that never change would
      * have it ask forever, so a test needs a limit.
      */
    def moving(store: Store[Task, Visitors.model.type], shelves: List[ShelfId], moments: Int) =
      def counting(answers: Set[Map[ShelfId, Long]]): Task[Set[Map[ShelfId, Long]]] =
        store
          .countAll(Visited.lastAt)(shelves)
          .map(answers + _)
          .flatMap(answers => if answers.sizeIs < moments then counting(answers) else ZIO.succeed(answers))
      store.seed(author)(visit(ada, front)) *>
        counting(Set.empty)
          .raceFirst((store.seed(author)(visit(ada, back)) *> store.seed(author)(visit(ada, front))).forever)

    /** Two members were last at the front, and one at the back. */
    val visits = scenario(Visited, "The members who were last at a shelf are counted")
      .givenEvents(author)(visit(ada, front), visit(bob, front), visit(cleo, back))

    suite("Counts")(
      on("a lookup counts the rows it matches with its argument, and none is zero"): store =>
        for
          empty <- store.count(Visited.lastAt)(front)
          _ <- store.seed(author)(visit(bob, front), visit(ada, back), visit(cleo, front), lend(dora))
          atFront <- store.count(Visited.lastAt)(front)
          atAttic <- store.count(Visited.lastAt)(attic)
        yield assertTrue(empty == 0L, atFront == 2L, atAttic == 0L),
      on("a single lookup counts every row it matches, where finding two is a defect"): store =>
        for
          _ <- store.seed(author)(visit(ada, front), visit(bob, front), lend(bob), lend(ada), visit(cleo, front))
          found <- store.lookup(Visited.onlyAt)((front, 1)).exit
          several <- store.count(Visited.onlyAt)((front, 1))
          one <- store.count(Visited.onlyAt)((front, 0))
          none <- store.count(Visited.onlyAt)((back, 1))
        yield assertTrue(
          found == Exit.fail(Defect.Ambiguous(ReadModel.Id("Visiting", 1), "onlyAt")),
          several == 2L,
          one == 1L,
          none == 0L
        ),
      on("an ordered lookup counts every row, those without a value to order by as well"): store =>
        for
          _ <- store.seed(author)(lend(ada), visit(bob, front), visit(cleo, back), lend(dora), lend(eve))
          byShelf <- store.count(Visited.byShelf)(())
          mostLoans <- store.count(Visited.mostLoans)(())
        yield assertTrue(byShelf == 5L, mostLoans == 5L),
      on("each of several arguments has the count it has on its own, and one that matches nothing has zero"): store =>
        for
          _ <- store.seed(author)(visit(bob, front), visit(ada, back), visit(cleo, front), lend(dora))
          shelves <- store.countAll(Visited.lastAt)(List(attic, front, back))
          single <- store.countAll(Visited.onlyAt)(List((front, 0), (front, 1)))
        yield assertTrue(
          shelves == Map(front -> 2L, back -> 1L, attic -> 0L),
          single == Map((front, 0) -> 2L, (front, 1) -> 0L)
        ),
      on("no arguments have no counts, and an argument given twice has one"): store =>
        for
          _ <- store.seed(author)(visit(bob, front))
          none <- store.countAll(Visited.lastAt)(Nil)
          repeated <- store.countAll(Visited.lastAt)(List(front, attic, front, attic))
        yield assertTrue(none.isEmpty, repeated == Map(front -> 1L, attic -> 0L)),
      on("the counts of several arguments are as of one moment"): store =>
        moving(store, List(front, attic, back), moments = 2).map: answers =>
          assertTrue(
            answers == Set(Map(front -> 1L, attic -> 0L, back -> 0L), Map(front -> 0L, attic -> 0L, back -> 1L))
          )
      @@ TestAspect.timeout(Handovers.limit),
      on("tens of thousands of arguments are counted as of one moment, too"): store =>
        // More than a Postgres statement takes parameters, with the two counts that change at either end
        val others = List.tabulate(70_000)(index => ShelfId(s"shelf $index"))
        for
          _ <- store.seed(author)(visit(bob, others.head), visit(cleo, others.last))
          answers <- moving(store, front :: others ::: back :: Nil, moments = 2)
        yield assertTrue(
          answers.map(shelves => (shelves(front), shelves(back))) == Set((1L, 0L), (0L, 1L)),
          answers.map(_.removedAll(List(front, back)).filter((_, count) => count != 0)) ==
            Set(Map(others.head -> 1L, others.last -> 1L)),
          answers.forall(_.size == others.size + 2)
        )
      @@ TestAspect.timeout(Handovers.limit),
      on("a lookup answers with the keys alone in its order, those without a value to order by last"): store =>
        for
          empty <- store.lookupKeys(Visited.mostLoans)(())
          _ <- store.seed(author)(visit(bob, back), lend(ada), visit(cleo, front), lend(eve), lend(eve))
          mostLoans <- store.lookupKeys(Visited.mostLoans)(())
          byShelf <- store.lookupKeys(Visited.byShelf)(())
          byShelfDescending <- store.lookupKeys(Visited.byShelfDescending)(())
          atAttic <- store.lookupKeys(Visited.lastAt)(attic)
        yield assertTrue(
          empty.isEmpty,
          mostLoans == List(eve, ada, cleo, bob),
          byShelf == List(bob, cleo, ada, eve),
          byShelfDescending == List(cleo, bob, eve, ada),
          atAttic.isEmpty
        ),
      on("a single lookup answers with the key of every row it matches, where finding two is a defect"): store =>
        for
          _ <- store.seed(author)(visit(bob, front), visit(ada, front), visit(cleo, back))
          found <- store.lookup(Visited.onlyAt)((front, 0)).exit
          several <- store.lookupKeys(Visited.onlyAt)((front, 0))
          one <- store.lookupKeys(Visited.onlyAt)((back, 0))
        yield assertTrue(
          found == Exit.fail(Defect.Ambiguous(ReadModel.Id("Visiting", 1), "onlyAt")),
          several == List(ada, bob),
          one == List(cleo)
        ),
      on("a lookup of a global read model answers with the one key there is, or none"): store =>
        for
          unwritten <- store.lookupKeys(Tally.lent)(Bounds())
          _ <- store.seed(author)(lend(ada), lend(bob))
          lent <- store.lookupKeys(Tally.lent)(Bounds.atLeast(2))
          none <- store.lookupKeys(Tally.lent)(Bounds.atLeast(3))
        yield assertTrue(unwritten.isEmpty, lent == List(()), none.isEmpty),
      on("a lookup of a global read model counts its one row, or none"): store =>
        for
          unwritten <- store.count(Tally.lent)(Bounds())
          _ <- store.seed(author)(lend(ada), lend(bob))
          lent <- store.count(Tally.lent)(Bounds.atLeast(2))
          none <- store.count(Tally.lent)(Bounds.atLeast(3))
        yield assertTrue(unwritten == 0L, lent == 1L, none == 0L),
      on("an inline read model's counts reflect a command's events when execute returns"): store =>
        import io.taig.grimm.Fixture.*
        for
          _ <- store.seed(author)(lend(ada))
          returned <- store.execute(giveBack)(Returned(BookId("1"), back, Some(ada)), author)
          atBack <- store.count(Visited.lastAt)(back)
        yield assertTrue(returned.isRight, atBack == 1L)
      ,
      test("a row that doesn't decode is counted and has a key, as no state is read, where finding it is a defect"):
        Conformance.deployed(database, Visitors.model): (store, backend, _) =>
          val visited = Store.readModels(Visitors.model).find(_.id == Visited.id).get
          for
            _ <- store.seed(author)(lend(ada), lend(bob))
            head <- backend.head
            broken = Backend.Folded(
              Backend.Row(List("ada"), Json.fromString("text"), head),
              Map(List("loans") -> Json.fromInt(1))
            )
            _ <- backend.transaction(_.write(visited, List(broken), overwrite = true))
            found <- store.lookup(Visited.byLoans)(1).either
            counted <- store.count(Visited.byLoans)(1)
            keys <- store.lookupKeys(Visited.byLoans)(1)
          yield assertTrue(
            keys == List(ada, bob),
            found.left.toOption.collect { case undecodable: Defect.UndecodableRow => undecodable.key } ==
              Some(List("ada")),
            counted == 2L
          )
      ,
      test("a scenario expects how many rows a lookup matches, whatever it answers with"):
        for
          atFront <- runner.run(visits.thenCounted(Visited.lastAt)(front, 2))
          atAttic <- runner.run(visits.thenCounted(Visited.lastAt)(attic, 0))
          single <- runner.run(visits.thenCounted(Visited.onlyAt)((front, 0), 2))
          paged <- runner.run(visits.thenCounted(Visited.mostLoans)((), 3))
          mistaken <- runner.run(visits.thenCounted(Visited.lastAt)(front, 3))
        yield assertTrue(
          List(atFront, atAttic, single, paged).forall(_ == Result.Passed),
          mistaken == Result.Failed(
            Outcome.Counted("lastAt", List(Json.fromString("front")), 3),
            Outcome.Counted("lastAt", List(Json.fromString("front")), 2)
          )
        )
      ,
      test("a scenario of a count is written as JSON and read back, and is invalid if the lookup doesn't take it"):
        val scenario = visits.thenCounted(Visited.onlyAt)((front, 0), 2)
        val written = JsonCirce.encoder(Scenario.schema)(scenario)
        def counted(lookup: String, arguments: Json*) =
          runner.run(scenario.copy(expected = Outcome.Counted(lookup, arguments.toList, 0)))
        for
          unknown <- counted("nearby", Json.fromString("front"))
          missing <- counted("byLoans")
        yield assertTrue(
          written.hcursor.downField("then").focus == Some(
            Json.obj(
              "outcome" -> Json.fromString("counted"),
              "lookup" -> Json.fromString("onlyAt"),
              "arguments" -> Json.arr(Json.fromString("front"), Json.fromInt(0)),
              "count" -> Json.fromInt(2)
            )
          ),
          Scenario.decoder(Visitors.model).decodeJson(written) == Right(scenario),
          unknown == Result.Invalid("The read model Visiting has no lookup nearby"),
          missing == Result.Invalid("The lookup byLoans takes 1 arguments, not 0")
        )
      ,
      test(
        "a lookup of every kind and answer counts the rows it finds with the same argument, alone or not, and has their keys"
      ):
        check(Gen.listOfBounded(0, 12)(Agreement.labelling)): rows =>
          Conformance
            .store(database, Agreement.model)
            .use: store =>
              store.seed(())(rows.map(Agreement.labelled(_))*) *>
                ZIO.foreach(compared(store)): compared =>
                  (compared.found <*> compared.counted <*> compared.together <*> compared.keys)
                    .map((found, counted, together, keys) => (compared.lookup, found, counted, together, keys))
            .map: answers =>
              assertTrue(
                answers.filterNot((_, found, counted, together, keys) =>
                  found.size == counted && together.contains(counted) && keys == found
                ) == Nil
              )
      @@ TestAspect.samples(10)
    )
