package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Resource
import io.circe.Json
import io.taig.grimm.Lockers
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Staff
import io.taig.grimm.Tag
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import zio.Exit
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID

/** The contract every backend keeps, as fixed interleavings of its operations, plus the fixture library's scenarios run
  * on a store over it. A backend passes when every test here passes on a fresh instance from `backend`.
  */
object Conformance:
  def apply(backend: Resource[Task, Backend[Task]]): Spec[Any, Throwable] =
    suite("Conformance")(interleavings(backend), scenarios(backend), constraints(backend))

  /** An event of `eventType` with `tags` and the id `n`, so ids are unique unless a test repeats one on purpose. */
  def event(n: Long, eventType: String, tags: Tag*): NewEvent =
    NewEvent(UUID(0, n), eventType, version = 1, tags.toList, Json.obj(), Json.obj(), Instant.EPOCH)

  def item(types: String*)(tags: Tag*): QueryItem = QueryItem(NonEmptySet.of(types.head, types.tail*), tags.toSet)

  def query(items: QueryItem*): Query = Query.Items(NonEmptyList.fromListUnsafe(items.toList))

  val red: Tag = Tag("Colour", "red")
  val blue: Tag = Tag("Colour", "blue")

  def interleavings(acquire: Resource[Task, Backend[Task]]): Spec[Any, Throwable] =
    def on(name: String)(f: Backend[Task] => Task[TestResult]) = test(name)(acquire.use(f))

    suite("Backend")(
      on("an empty store's head is the start, and a read up to it returns nothing"): backend =>
        for
          head <- backend.head
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(head == Position.start, events.isEmpty),
      on("an append returns increasing positions in order, the last of them the new head"): backend =>
        for
          first <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "B")), condition = None)
          second <- backend.append(NonEmptyList.of(event(3, "A")), condition = None)
          head <- backend.head
          positions = first.toOption.toList.flatMap(_.toList) ++ second.toOption.toList.flatMap(_.toList)
        yield assertTrue(
          positions.size == 3,
          positions.map(_.value) == positions.map(_.value).sorted.distinct,
          positions.headOption.forall(_.value > Position.start.value),
          positions.lastOption.contains(head)
        ),
      on("a read is bounded by `after` exclusively and by `upTo` inclusively"): backend =>
        for
          appended <- backend.append(NonEmptyList.of(event(1, "A"), event(2, "A"), event(3, "A")), condition = None)
          positions = appended.toOption.toList.flatMap(_.toList)
          middle <- backend.read(Query.All, positions(0), positions(1)).compile.toList
          all <- backend.read(Query.All, Position.start, positions(2)).compile.toList
        yield assertTrue(
          middle.map(_.id) == List(UUID(0, 2)),
          all.map(_.id) == List(UUID(0, 1), UUID(0, 2), UUID(0, 3))
        ),
      on("a read up to a head never returns what was appended after it"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          head <- backend.head
          _ <- backend.append(NonEmptyList.of(event(2, "A")), condition = None)
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(events.map(_.id) == List(UUID(0, 1))),
      on("a read returns what the query selects, as it was appended, in order"): backend =>
        val events =
          NonEmptyList.of(event(1, "A", red), event(2, "B", red), event(3, "A", blue), event(4, "A", red, blue))
        for
          _ <- backend.append(events, condition = None)
          head <- backend.head
          read = (query: Query) =>
            backend.read(query, Position.start, head).compile.toList.map(_.map(_.id.getLeastSignificantBits))
          redAs <- read(query(item("A")(red)))
          either <- read(query(item("B")(), item("A")(blue)))
          all <- read(Query.All)
          stored <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(
          redAs == List(1L, 4L),
          either == List(2L, 3L, 4L),
          all == List(1L, 2L, 3L, 4L),
          stored.map(event =>
            (event.id, event.eventType, event.version, event.tags, event.data, event.metadata, event.recorded)
          ) ==
            events.toList.map(event =>
              (event.id, event.eventType, event.version, event.tags, event.data, event.metadata, event.recorded)
            )
        )
      ,
      on("an unconditional append always appends"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          appended <- backend.append(NonEmptyList.of(event(2, "A")), condition = None)
        yield assertTrue(appended.isRight),
      on("a conditional append appends when nothing it selects came after its position"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A", red)), condition = None)
          head <- backend.head
          // Selected, but not after the head; after the head, but not selected
          _ <- backend.append(NonEmptyList.of(event(2, "B", red), event(3, "A", blue)), condition = None)
          appended <- backend.append(NonEmptyList.of(event(4, "A")), Some(AppendCondition(query(item("A")(red)), head)))
        yield assertTrue(appended.isRight),
      on("read, then a foreign append, then a conditional append: the conditional one conflicts and appends nothing"):
        backend =>
          val selected = query(item("A")(red))
          for
            head <- backend.head
            _ <- backend.read(selected, Position.start, head).compile.toList
            _ <- backend.append(NonEmptyList.of(event(1, "A", red)), condition = None)
            before <- backend.head
            appended <- backend.append(NonEmptyList.of(event(2, "B")), Some(AppendCondition(selected, head)))
            after <- backend.head
          yield assertTrue(appended == Left(Backend.Conflict), before == after)
      ,
      test("of a decision on A and one on A + B, appended at once, exactly one succeeds"):
        // Overlapping, unequal boundaries: each appends an event the other's condition selects
        val onA = AppendCondition(query(item("A")()), Position.start)
        val onAB = AppendCondition(query(item("A")(), item("B")()), Position.start)
        val race = acquire.use: backend =>
          for
            results <- backend
              .append(NonEmptyList.of(event(1, "A")), Some(onA))
              .zipPar(backend.append(NonEmptyList.of(event(2, "A"), event(3, "B")), Some(onAB)))
            head <- backend.head
            stored <- backend.read(Query.All, Position.start, head).compile.toList
          yield (List(results._1, results._2).count(_.isRight), stored.size)
        ZIO
          .foreach(List.range(0, 100))(_ => race)
          .map(runs => assertTrue(runs.forall((succeeded, stored) => succeeded == 1 && (stored == 1 || stored == 2))))
      ,
      on("each event keeps the version it was appended at, and a query selects every version"): backend =>
        val events = NonEmptyList.of(event(1, "A", red).copy(version = 1), event(2, "A", red).copy(version = 3))
        for
          appended <- backend.append(events, condition = None)
          head <- backend.head
          selected <- backend.read(query(item("A")(red)), Position.start, head).compile.toList
          // After the event at version 1, the one at version 3 is what a condition selects
          first = appended.toOption.fold(Position.start)(_.head)
          conflicting <- backend.append(
            NonEmptyList.of(event(3, "B")),
            Some(AppendCondition(query(item("A")(red)), first))
          )
        yield assertTrue(
          selected.map(event => (event.id, event.version)) == List(UUID(0, 1) -> 1, UUID(0, 2) -> 3),
          conflicting == Left(Backend.Conflict)
        )
      ,
      on("a bare tag is stored and matched like a valued one"): backend =>
        val rare = Tag("Rare", None)
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A", rare, red), event(2, "A", red)), condition = None)
          head <- backend.head
          marked <- backend.read(query(item("A")(rare)), Position.start, head).compile.toList
        yield assertTrue(marked.map(event => (event.id, event.tags)) == List(UUID(0, 1) -> List(rare, red)))
      ,
      on("an id that is stored already is a defect, and nothing is appended"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- backend.append(NonEmptyList.of(event(2, "A"), event(1, "A")), condition = None).exit
          head <- backend.head
          stored <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), stored.size == 1),
      on("an id that is stored already is a defect even when the condition selects an event"): backend =>
        for
          _ <- backend.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- backend
            .append(NonEmptyList.of(event(1, "A")), Some(AppendCondition(query(item("A")()), Position.start)))
            .exit
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1)))),
      on("an id repeated within one append is a defect, and nothing is appended"): backend =>
        for
          failed <- backend.append(NonEmptyList.of(event(1, "A"), event(1, "B")), condition = None).exit
          head <- backend.head
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), head == Position.start)
    )

  def scenarios(backend: Resource[Task, Backend[Task]]): Spec[Any, Throwable] =
    import LibraryScenarios.library
    val runner = StoreRunner(library, Store[Task](library, backend))
    suite("The fixture library on a store")(
      LibraryScenarios.commands.map(scenario =>
        test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
      )*
    )

  def constraints(backend: Resource[Task, Backend[Task]]): Spec[Any, Throwable] =
    val lockers = StoreRunner(Lockers.model, Store[Task](Lockers.model, backend))
    val staff = StoreRunner(Staff.model, Store[Task](Staff.model, backend))
    suite("The fixture's constraints on a store")(
      (LockerScenarios.commands.map(scenario =>
        test(scenario.title)(lockers.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ) ++ StaffScenarios.commands.map(scenario =>
        test(scenario.title)(staff.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ))*
    )
