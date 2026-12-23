package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** Fetching several rows of a read model with one call, as every store answers it: each key as fetching it alone does,
  * all of them as of one moment.
  */
object Fetches:
  import io.taig.grimm.Fixture.*
  import Inventory.*

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Store[Task, Inventory.model.type] => Task[TestResult]) =
      test(name)(Conformance.store(database, Inventory.model).use(body))

    /** What fetching the mentions of `shelves` answers, again and again while books move from the front to the back,
      * each move a mention of both at once, until the answers are of `moments` different moments.
      */
    def moving(store: Store[Task, Inventory.model.type], shelves: List[ShelfId], moments: Int) =
      def fetching(answers: Set[Map[ShelfId, Int]]): Task[Set[Map[ShelfId, Int]]] =
        store
          .getAll(ShelfMentions, shelves)
          .map(answers + _)
          .flatMap(answers => if answers.sizeIs < moments then fetching(answers) else ZIO.succeed(answers))
      fetching(Set.empty).raceFirst(store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))).forever)

    suite("Fetching several rows")(
      on("every key has an entry, one no event was folded into the projection's initial state"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
          shelves <- store.getAll(ShelfMentions, List(front, attic, back))
        yield assertTrue(shelves == Map(front -> 2, attic -> 0, back -> 1)),
      on("no keys have no entries, and a key given twice has one"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          none <- store.getAll(ShelfMentions, Nil)
          repeated <- store.getAll(ShelfMentions, List(front, attic, front, attic))
        yield assertTrue(none.isEmpty, repeated == Map(front -> 1, attic -> 0)),
      on("a global read model's one row has the one key there is"): store =>
        for
          before <- store.getAll(AllMoves, List(()))
          _ <- store.seed(author)(bookMoved(BookMoved(BookId("1"), front, back)))
          after <- store.getAll(AllMoves, List((), ()))
          none <- store.getAll(AllMoves, Nil)
        yield assertTrue(before == Map(() -> 0), after == Map(() -> 1), none.isEmpty),
      on("a key finds its row whatever text it is, when it is folded and when it is read"): store =>
        val shelves =
          List("", " ", "NULL", "null", "a,b", "{a}", "\"a\"", "a\\b", "a\\", "'a'", "a\nb", "ä", "\uD83D\uDCDA").map(
            ShelfId(_)
          )
        for
          _ <- store.seed(author)(shelves.map(shelf => shelfBuilt(ShelfBuilt(shelf, 4)))*)
          _ <- store.seed(author)(shelves.map(shelf => shelfBuilt(ShelfBuilt(shelf, 4)))*)
          together <- store.getAll(ShelfMentions, shelves)
          alone <- ZIO.foreach(shelves)(store.get(ShelfMentions, _))
        yield assertTrue(together == shelves.map(_ -> 2).toMap, alone == shelves.map(_ => 2))
      ,
      on("the rows one append changes are read all changed or all unchanged"): store =>
        moving(store, List(front, back), moments = 25).map: answers =>
          assertTrue(answers.filter(shelves => shelves(front) != shelves(back)).isEmpty),
      on("tens of thousands of keys are read as of one moment, too"): store =>
        // More than a Postgres statement takes parameters, with the two rows that change at either end
        val others = List.tabulate(70_000)(index => ShelfId(s"shelf $index"))
        for
          _ <- store.seed(author)(others.take(500).map(shelf => shelfBuilt(ShelfBuilt(shelf, 4)))*)
          answers <- moving(store, front :: others ::: back :: Nil, moments = 3)
        yield assertTrue(
          answers.filter(shelves => shelves(front) != shelves(back)).isEmpty,
          answers.map(_.removedAll(List(front, back))) ==
            Set(others.zipWithIndex.map((shelf, index) => shelf -> (if index < 500 then 1 else 0)).toMap)
        )
      ,
      test("a row that doesn't decode fails the read, naming its key, and only a read that asks for it"):
        Conformance.deployed(database, Inventory.model): (store, backend, _) =>
          val mentions = Store.readModels(Inventory.model).find(_.id == ShelfMentions.id).get
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), shelfBuilt(ShelfBuilt(back, 4)))
            head <- backend.head
            broken = Backend.Folded(Backend.Row(List("back"), Json.fromString("text"), head), Map.empty)
            _ <- backend.transaction(_.write(mentions, List(broken), overwrite = true))
            refused <- store.getAll(ShelfMentions, List(front, back, attic)).exit
            alone <- store.get(ShelfMentions, back).exit
            others <- store.getAll(ShelfMentions, List(front, attic))
          yield assertTrue(
            refused.causeOption.flatMap(_.failureOption).exists {
              case Defect.UndecodableRow(id, key, _) => id == ShelfMentions.id && key == List("back")
              case _                                 => false
            },
            refused == alone,
            others == Map(front -> 1, attic -> 0)
          )
      ,
      test("an async read model's rows are read as far as its runner caught them up"):
        Conformance
          .store(database, Deliveries.model)
          .use: store =>
            for
              _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
              before <- store.getAll(Deliveries.Mentions, List(front, back))
              _ <- store.settle
              after <- store.getAll(Deliveries.Mentions, List(front, back))
            yield assertTrue(before == Map(front -> 0, back -> 0), after == Map(front -> 2, back -> 1))
      ,
      test("personal values are read revealed, and those of an erased subject shredded"):
        import Erasing.*
        Conformance
          .store(database, Erasing.model)
          .use: store =>
            val members = List(ada, grace, linus)
            for
              _ <- store
                .seed(author)(introduce(ada, "Ada", phone = Some("+44 20 7946 0001")), introduce(grace, "Grace"))
              _ <- store.settle
              before <- store.getAll(Directory, members)
              _ <- store.seed(author)(memberErased(MemberErased(ada)))
              _ <- store.settle
              after <- store.getAll(Directory, members)
              phones <- store.getAll(PhoneBook, members)
            yield assertTrue(
              before == Map(
                ada -> Some(Profile(Revealed(ada, "Ada"), Some(Revealed(ada, "+44 20 7946 0001")))),
                grace -> Some(Profile(Revealed(grace, "Grace"), None)),
                linus -> None
              ),
              after == Map(
                ada -> Some(Profile(Shredded(ada), Some(Shredded(ada)))),
                grace -> Some(Profile(Revealed(grace, "Grace"), None)),
                linus -> None
              ),
              phones == Map(ada -> Some(Shredded(ada)), grace -> None, linus -> None)
            )
    )
