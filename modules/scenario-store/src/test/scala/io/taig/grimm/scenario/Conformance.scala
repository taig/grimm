package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Resource
import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Async
import io.taig.grimm.Bound
import io.taig.grimm.Bounds
import io.taig.grimm.Circle
import io.taig.grimm.Contains
import io.taig.grimm.Cursor
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Lockers
import io.taig.grimm.Lookup
import io.taig.grimm.Near
import io.taig.grimm.Overlaps
import io.taig.grimm.Page
import io.taig.grimm.Paged
import io.taig.grimm.Point
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.Range
import io.taig.grimm.ReadModel
import io.taig.grimm.Staff
import io.taig.grimm.Tag
import io.taig.grimm.command
import io.taig.grimm.global
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.rejection
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Commits
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Encryption
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import zio.Clock
import zio.Exit
import zio.Promise
import zio.Ref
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
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

/** The contract every backend keeps, as fixed interleavings of its operations, plus the fixture library's scenarios,
  * inline read models and read model versions run on a store over it. A backend passes when every test here passes on a
  * fresh database from `database`.
  */
object Conformance:
  /** A fresh database, empty and used by nothing else, which the factory opens as a backend any number of times: one
    * after another, as successive deploys do.
    */
  type Database = Task[Backend.Factory[Task]]

  def apply(database: Database): Spec[Any, Throwable] =
    suite("Conformance")(
      interleavings(database),
      transactions(database),
      scenarios(database),
      constraints(database),
      WithoutSchemas(database),
      Steps(database),
      Races(database),
      readModels(database),
      lookups(database),
      Omissions(database),
      Orderings(database),
      Dues(database),
      Counts(database),
      Elements(database),
      Memberships(database),
      Exclusions(database),
      versions(database),
      Taggings(database),
      Takeovers(database),
      Deploys(database),
      Handovers(database),
      Migrations(database),
      catchUps(database),
      Fetches(database),
      OwnWrites(database),
      Refusals(database),
      Lengths(database),
      Beginnings(database),
      Roundtrips(database),
      KeyOrders(database),
      NumberForms(database),
      Encrypted(database),
      Erased(database),
      signals(database),
      Automations(database),
      Imports(database),
      Ports(database),
      SettingAside(database),
      Pauses(database)
    )

  /** The registration of a runner at `position`, which failed last as `failure` says, if it did, and never paused. */
  def registered(position: Position, failure: Option[Backend.Failure] = None): Backend.Registration =
    Backend.Registration(position, failure)

  /** The keys of the rows of a paged `lookup`, `size` rows at a time, each page past the cursor of the one before,
    * printed and parsed.
    */
  def walked[S](lookup: Page => Task[Paged[Lookup.Row[String, S]]], size: Int = 1): Task[List[String]] =
    def from(after: Option[Cursor]): Task[List[String]] =
      lookup(Page(size, after)).flatMap: page =>
        val keys = page.rows.map(_.key)
        page.next.fold(ZIO.succeed(keys)): next =>
          ZIO
            .fromOption(Cursor.parse(next.print))
            .orElseFail(IllegalStateException("A cursor doesn't read back"))
            .flatMap(cursor => from(Some(cursor)).map(keys ++ _))
    from(after = None)

  /** A store of `model` over a fresh database from `database`, reporting to `signals`. */
  def store[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      database: Database,
      model: X,
      settings: Store.Settings = Store.Settings.default,
      signals: Signal => Task[Unit] = Signal.ignore[Task]
  ): Resource[Task, Store[Task, X]] =
    Resource.eval(database).flatMap(Store[Task](model, _, settings, signals))

  /** An event of `eventType` with `tags` and the id `id`, so ids are unique unless a test repeats one on purpose. */
  def event(id: Long, eventType: String, tags: Tag*): NewEvent =
    NewEvent(UUID(0, id), eventType, version = 1, tags.toList, Json.obj(), Json.obj(), Instant.EPOCH)

  def item(types: String*)(tags: Tag*): QueryItem = QueryItem(NonEmptySet.of(types.head, types.tail*), tags.toSet)

  def query(items: QueryItem*): Query = Query.Items(NonEmptyList.fromListUnsafe(items.toList))

  val red: Tag = Tag("Colour", "red")
  val blue: Tag = Tag("Colour", "blue")

  def interleavings(database: Database): Spec[Any, Throwable] =
    val acquire = Resource.eval(database).flatMap(_.backend)
    def on(name: String)(body: Backend[Task] => Task[TestResult]) = test(name)(acquire.use(body))

    val Seq(first, second) = Seq(Store.readModels(Inventory.model), Store.readModels(Inventory.Versions.bumped))
      .map(_.find(_.id.name == "Mentions").get): @unchecked

    /** A backend that keeps both versions of the inventory's inline mentions. */
    def keeping(name: String)(body: Backend[Task] => Task[TestResult]) =
      test(name)(Resource.eval(database).flatMap(_.open(List(first, second))).use(body))

    suite("Backend")(
      on("an empty store's head is the start, and a read up to it returns nothing"): backend =>
        for
          head <- backend.head
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(head == Position.start, events.isEmpty),
      on("a read is bounded by `after` exclusively and by `upTo` inclusively"): backend =>
        for
          appended <- backend.appending(
            _.insert(NonEmptyList.of(event(1, "A"), event(2, "A"), event(3, "A")), condition = None)
          )
          positions = appended.toOption.toList.flatMap(_.toList).map(_.position)
          middle <- backend.read(Query.All, positions(0), positions(1)).compile.toList
          all <- backend.read(Query.All, Position.start, positions(2)).compile.toList
        yield assertTrue(
          middle.map(_.id) == List(UUID(0, 2)),
          all.map(_.id) == List(UUID(0, 1), UUID(0, 2), UUID(0, 3))
        ),
      on("a read up to a head never returns what was appended after it"): backend =>
        for
          _ <- backend.appending(_.insert(NonEmptyList.of(event(1, "A")), condition = None))
          head <- backend.head
          _ <- backend.appending(_.insert(NonEmptyList.of(event(2, "A")), condition = None))
          events <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(events.map(_.id) == List(UUID(0, 1))),
      on("a read returns what the query selects, as it was appended, in order"): backend =>
        val events =
          NonEmptyList.of(event(1, "A", red), event(2, "B", red), event(3, "A", blue), event(4, "A", red, blue))
        for
          _ <- backend.appending(_.insert(events, condition = None))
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
      on("a bare tag is stored and matched like a valued one"): backend =>
        val rare = Tag("Rare", None)
        for
          _ <- backend.appending(
            _.insert(NonEmptyList.of(event(1, "A", rare, red), event(2, "A", red)), condition = None)
          )
          head <- backend.head
          marked <- backend.read(query(item("A")(rare)), Position.start, head).compile.toList
        yield assertTrue(marked.map(event => (event.id, event.tags)) == List(UUID(0, 1) -> List(rare, red)))
      ,
      appends(database),
      swapping(on, "an automation", RunnerId.Automation("Notify"), RunnerId.Automation("Translate")),
      swapping(
        on,
        "the erasure runner",
        RunnerId.Erasure(Fingerprint.erasure(Map("MemberErased" -> Set("Member"), "AccountClosed" -> Set("Member")))),
        RunnerId.Erasure(Fingerprint.erasure(Map("MemberErased" -> Set("Member"))))
      ),
      on("a swap that would insert, delete or move a read model version's checkpoint is refused"): backend =>
        val version = RunnerId.ReadModel(ReadModel.Id("Mentions", 1))
        for
          inserted <- backend.swap(version, from = None, Some(Backend.Registration(Position.start, None))).exit
          deleted <- backend.swap(version, Some(registered(Position.start)), next = None).exit
          moved <- backend.swap(version, Some(registered(Position.start)), Some(registered(Position(1)))).exit
        yield assertTrue(
          List(inserted, deleted, moved).forall(_ == Exit.fail(Defect.Unswappable(ReadModel.Id("Mentions", 1))))
        )
      ,
      keeping(
        "registering a read model version inserts its registration at the start, which registering it again keeps"
      ): backend =>
        val id = RunnerId.ReadModel(first.id)
        for
          _ <- backend.register(first)
          registered <- backend.registry
          _ <- backend.appending(_.insert(NonEmptyList.of(event(1, "Unhandled")), condition = None))
          head <- backend.head
          _ <- backend.transaction(_.move(first, Position.start, head))
          _ <- backend.register(first)
          again <- backend.registry
          versions <- backend.versions
        yield assertTrue(
          registered == Map(id -> Backend.Registration(Position.start, failure = None)),
          again == Map(id -> Backend.Registration(head, failure = None)),
          versions == List(Backend.Version(first.id, first.fingerprint, current = false, maintained = false))
        )
      ,
      test("an append moves the checkpoint of every inline read model version that folds it to where it ends"):
        import io.taig.grimm.Fixture.*
        import Inventory.*
        deployed(database, Inventory.model): (store, backend, _) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), shelfBuilt(ShelfBuilt(back, 4)))
            head <- backend.head
            registry <- backend.registry
          yield assertTrue(
            head.value > Position.start.value,
            registry.get(RunnerId.ReadModel(ShelfMentions.id)) == Some(Backend.Registration(head, failure = None))
          )
      ,
      keeping("replacing a read model version deletes the registrations of the versions it drops"): backend =>
        for
          _ <- backend.register(first)
          _ <- backend.replace(first)
          // A version bump: the new version is built beside the current one, then replaces it
          _ <- backend.register(second)
          both <- backend.registry
          _ <- backend.replace(second)
          registry <- backend.registry
        yield assertTrue(
          both.keySet == Set(RunnerId.ReadModel(first.id), RunnerId.ReadModel(second.id)),
          registry == Map(RunnerId.ReadModel(second.id) -> Backend.Registration(Position.start, failure = None))
        ),
      keeping("a swap on a read model version records its failure and clears it, keeping its checkpoint"): backend =>
        val id = RunnerId.ReadModel(first.id)
        val failure = Backend.Failure(Position(3), "java.lang.ArithmeticException")
        for
          _ <- backend.register(first)
          recorded <- backend.swap(
            id,
            Some(registered(Position.start)),
            Some(registered(Position.start, Some(failure)))
          )
          failed <- backend.registry
          cleared <- backend.swap(id, Some(registered(Position.start, Some(failure))), Some(registered(Position.start)))
          recovered <- backend.registry
          stale <- backend.swap(id, Some(registered(Position(1))), Some(registered(Position(1), Some(failure))))
          unregistered <- backend.swap(
            RunnerId.ReadModel(second.id),
            Some(registered(Position.start)),
            Some(registered(Position.start, Some(failure)))
          )
          kept <- backend.registry
        yield assertTrue(
          recorded,
          failed == Map(id -> Backend.Registration(Position.start, Some(failure))),
          cleared,
          recovered == Map(id -> Backend.Registration(Position.start, failure = None)),
          !stale,
          !unregistered,
          kept == recovered
        )
    )

  /** What the store relies on a backend's transactions for that no append, catch-up or rebuild shows (ADR 0032): on a
    * backend that keeps the inventory's mentions, and, for what takes several read models at once (ADR 0045), on one
    * that keeps four read models of returns, all registered.
    */
  def transactions(database: Database): Spec[Any, Throwable] =
    val mentions = Store.readModels(Inventory.model).find(_.id.name == "Mentions").get
    val id = RunnerId.ReadModel(mentions.id)

    val Seq(shelved, brought, returning, seen) =
      Seq(Returns.ShelfReturns.id, Returns.MemberReturns.id, Returns.AllReturns.id, Returns.LastShelves.id)
        .map(id => Store.readModels(Returns.eight).find(_.id == id).get): @unchecked

    /** On a backend that keeps `readModels`, registered. */
    def keeping(readModels: Backend.ReadModel*)(name: String)(body: Backend[Task] => Task[TestResult]) =
      test(name):
        Resource
          .eval(database)
          .flatMap(_.open(readModels.toList))
          .evalTap(backend => readModels.toList.traverse_(backend.register))
          .use(body)

    def on(name: String) = keeping(mentions)(name)

    /** On a backend that keeps read models of returns by shelf, by member, globally and by member again. */
    def onSeveral(name: String) = keeping(shelved, brought, returning, seen)(name)

    /** A row at `key`, a shelf or a member, counting `count`, folded up to `position`. */
    def row(key: String, count: Int, position: Long): Backend.Folded =
      Backend.Folded(Backend.Row(List(key), Json.fromInt(count), Position(position)), Map.empty)

    /** The one row of a global read model, counting `count`, folded up to `position`. */
    def everywhere(count: Int, position: Long): Backend.Folded =
      Backend.Folded(Backend.Row(Nil, Json.fromInt(count), Position(position)), Map.empty)

    /** The rows of mentions at the front, at the back and in the attic, those that exist, by their keys. */
    def shelves(transaction: Backend.Transaction[Task]): Task[Map[List[String], Backend.Row]] =
      transaction
        .rows(NonEmptyList.one(mentions -> List(List("front"), List("back"), List("attic"))))
        .map(_.getOrElse(mentions.id, Nil).map(row => row.key -> row).toMap)

    val failing = ZIO.fail(IllegalStateException("Failing on purpose"))
    val failure = Backend.Failure(Position(3), "java.lang.ArithmeticException")

    suite("Transactions")(
      on("a transaction that fails leaves nothing it wrote, moved or advanced"): backend =>
        for
          _ <- backend.swap(id, Some(registered(Position.start)), Some(registered(Position.start, Some(failure))))
          failed <- backend
            .transaction: transaction =>
              transaction.write(mentions, List(row("front", 1, 2)), overwrite = false) *>
                transaction.move(mentions, Position.start, Position(4)) *>
                transaction.advance(NonEmptyList.one(mentions -> List(row("back", 1, 6))), Position(6)) *>
                failing
            .exit
          front <- stateOf(backend, mentions.id, "front")
          back <- stateOf(backend, mentions.id, "back")
          registry <- backend.registry
        yield assertTrue(
          failed.isFailure,
          front.isEmpty,
          back.isEmpty,
          registry == Map(id -> Backend.Registration(Position.start, Some(failure)))
        ),
      on("an appending transaction that fails leaves nothing it inserted, wrote or advanced"): backend =>
        for
          failed <- backend
            .appending: transaction =>
              transaction.insert(NonEmptyList.of(event(1, "A")), condition = None) *>
                transaction.advance(NonEmptyList.one(mentions -> List(row("front", 1, 2))), Position(6)) *>
                failing
            .exit
          head <- backend.head
          front <- stateOf(backend, mentions.id, "front")
          checkpoint <- checkpointOf(backend, mentions.id)
          // Its id was never stored
          again <- backend.appending(_.insert(NonEmptyList.of(event(1, "A")), condition = None))
        yield assertTrue(
          failed.isFailure,
          head == Position.start,
          front.isEmpty,
          checkpoint.contains(Position.start),
          again.isRight
        ),
      on("a transaction reads what it wrote, which others see only once it commits"): backend =>
        val events = NonEmptyList.of(event(1, "A", red), event(2, "B"), event(3, "A"))
        for
          (inside, outside) <- backend.appending: transaction =>
            for
              inserted <- transaction.insert(events, condition = None)
              _ <- transaction.write(mentions, List(row("front", 1, 2)), overwrite = false)
              head <- transaction.head
              all <- transaction.events(Query.All, Position.start, head, limit = None)
              first <- transaction.events(query(item("A")()), Position.start, head, limit = Some(1))
              rows <- shelves(transaction)
              // Through the backend, as another node reads
              headOutside <- backend.head
              frontOutside <- stateOf(backend, mentions.id, "front")
            yield ((inserted, head, all, first, rows), (headOutside, frontOutside))
          (inserted, head, all, first, rows) = inside
          committed <- backend.head
          stored <- backend.read(Query.All, Position.start, committed).compile.toList
          front <- stateOf(backend, mentions.id, "front")
        yield assertTrue(
          inserted.map(_.toList) == Right(all),
          all.map(_.id) == events.toList.map(_.id),
          all.lastOption.map(_.position).contains(head),
          first.map(_.id) == List(UUID(0, 1)),
          rows == Map(List("front") -> Backend.Row(List("front"), Json.fromInt(1), Position(2))),
          outside == (Position.start, None),
          committed == head,
          stored == all,
          front.contains(Json.fromInt(1))
        )
      ,
      on("of two transactions that move one checkpoint from the same position, the second waits and moves nothing"):
        backend =>
          def moving(to: Long)(transaction: Backend.Transaction[Task]): Task[Boolean] =
            transaction
              .move(mentions, Position.start, Position(to))
              .flatTap(transaction.write(mentions, List(row("front", to.toInt, to)), overwrite = true).whenA)
          for
            moved <- Promise.make[Nothing, Unit]
            first = backend.transaction: transaction =>
              // Holds on to its move, so the second one tries to move the checkpoint before this one commits
              moving(4)(transaction) <* moved.succeed(()) <* ZIO.withClock(Clock.ClockLive)(
                ZIO.sleep(zio.Duration.fromMillis(250))
              )
            second = moved.await *> backend.transaction(moving(6))
            results <- first.zipPar(second)
            front <- stateOf(backend, mentions.id, "front")
            checkpoint <- checkpointOf(backend, mentions.id)
          yield assertTrue(
            results == (true, false),
            front.contains(Json.fromInt(4)),
            checkpoint.contains(Position(4))
          )
      ,
      on("a write keeps a stored row at or above its position, and one that overwrites replaces it"): backend =>
        for
          _ <- backend.transaction(_.write(mentions, List(row("front", 1, 4), row("back", 1, 4)), overwrite = false))
          _ <- backend.transaction(_.write(mentions, List(row("front", 2, 4), row("back", 2, 2)), overwrite = false))
          kept <- backend.transaction(shelves)
          _ <- backend.transaction(_.write(mentions, List(row("front", 3, 6)), overwrite = false))
          _ <- backend.transaction(_.write(mentions, List(row("back", 4, 2)), overwrite = true))
          written <- backend.transaction(shelves)
        yield assertTrue(
          kept.view.mapValues(_.state).toMap == Map(List("front") -> Json.fromInt(1), List("back") -> Json.fromInt(1)),
          written == Map(
            List("front") -> Backend.Row(List("front"), Json.fromInt(3), Position(6)),
            List("back") -> Backend.Row(List("back"), Json.fromInt(4), Position(2))
          )
        ),
      on("an advance moves a checkpoint forward, and never back"): backend =>
        for
          _ <- backend.transaction(_.advance(NonEmptyList.one(mentions -> Nil), Position(6)))
          forward <- checkpointOf(backend, mentions.id)
          _ <- backend.transaction(_.advance(NonEmptyList.one(mentions -> Nil), Position(4)))
          back <- checkpointOf(backend, mentions.id)
        yield assertTrue(forward.contains(Position(6)), back.contains(Position(6))),
      onSeveral("one read answers the rows of several read models, each at its own keys, a global one's included"):
        backend =>
          for
            _ <- backend.transaction(_.write(shelved, List(row("front", 1, 2), row("back", 2, 4)), overwrite = false))
            // A member named like a shelf, so a row of one read model shows if it is taken for another's
            _ <- backend.transaction(_.write(brought, List(row("front", 3, 6)), overwrite = false))
            _ <- backend.transaction(_.write(returning, List(everywhere(4, 8)), overwrite = false))
            all <- backend.transaction(
              _.rows(
                NonEmptyList.of(
                  shelved -> List(List("back"), List("front"), List("back"), List("attic")),
                  returning -> List(Nil),
                  brought -> List(List("front"))
                )
              )
            )
            some <- backend.transaction(
              _.rows(NonEmptyList.of(shelved -> Nil, returning -> List(Nil), brought -> List(List("ada"))))
            )
            none <- backend.transaction(_.rows(NonEmptyList.of(shelved -> Nil, returning -> Nil)))
          yield assertTrue(
            all.view.mapValues(_.toSet).toMap == Map(
              shelved.id -> Set(row("front", 1, 2).row, row("back", 2, 4).row),
              returning.id -> Set(everywhere(4, 8).row),
              brought.id -> Set(row("front", 3, 6).row)
            ),
            all.get(shelved.id).map(_.size) == Some(2),
            some == Map(returning.id -> List(everywhere(4, 8).row)),
            none.isEmpty
          )
      ,
      onSeveral(
        "one advance writes the rows of several read models and moves all their checkpoints, one's without a row too"
      ): backend =>
        for
          _ <- backend.transaction(
            _.advance(
              NonEmptyList.of(
                shelved -> List(row("front", 1, 2), row("back", 2, 4)),
                brought -> Nil,
                returning -> List(everywhere(3, 4))
              ),
              Position(6)
            )
          )
          front <- stateOf(backend, shelved.id, "front")
          back <- stateOf(backend, shelved.id, "back")
          anywhere <- stateOf(backend, returning.id)
          registry <- backend.registry
        yield assertTrue(
          front.contains(Json.fromInt(1)),
          back.contains(Json.fromInt(2)),
          anywhere.contains(Json.fromInt(3)),
          registry.view.mapValues(_.checkpoint).toMap == Map(
            RunnerId.ReadModel(shelved.id) -> Position(6),
            RunnerId.ReadModel(brought.id) -> Position(6),
            RunnerId.ReadModel(returning.id) -> Position(6),
            // Not among those it advanced
            RunnerId.ReadModel(seen.id) -> Position.start
          )
        ),
      onSeveral("an advance judges each row and each checkpoint alone: one behind what is stored stays, others move"):
        backend =>
          for
            _ <- backend.transaction(_.advance(NonEmptyList.one(shelved -> List(row("front", 1, 4))), Position(8)))
            _ <- backend.transaction(
              _.advance(
                NonEmptyList.of(
                  shelved -> List(row("front", 2, 4), row("back", 2, 2)),
                  returning -> List(everywhere(2, 2))
                ),
                Position(6)
              )
            )
            front <- stateOf(backend, shelved.id, "front")
            back <- stateOf(backend, shelved.id, "back")
            anywhere <- stateOf(backend, returning.id)
            ahead <- checkpointOf(backend, shelved.id)
            moved <- checkpointOf(backend, returning.id)
          yield assertTrue(
            front.contains(Json.fromInt(1)),
            back.contains(Json.fromInt(2)),
            anywhere.contains(Json.fromInt(2)),
            ahead.contains(Position(8)),
            moved.contains(Position(6))
          )
      ,
      on("a runner lock released while a transaction of either kind runs stays released once it commits"): backend =>
        val node = UUID(1, 1)
        val at = Instant.parse("2000-01-01T00:00:00Z")
        for
          beforeTransaction <- backend.takeRunnerLock(node, at, 1.minute)
          _ <- backend.transaction: transaction =>
            backend.releaseRunnerLock(node) *>
              transaction.write(mentions, List(row("front", 1, 2)), overwrite = false)
          afterTransaction <- backend.runnerLockHolder(at)
          beforeAppending <- backend.takeRunnerLock(node, at, 1.minute)
          _ <- backend.appending: transaction =>
            backend.releaseRunnerLock(node) *>
              transaction.insert(NonEmptyList.of(event(1, "A")), condition = None)
          afterAppending <- backend.runnerLockHolder(at)
        yield assertTrue(beforeTransaction, afterTransaction.isEmpty, beforeAppending, afterAppending.isEmpty)
    )

  /** A backend over `factory` that keeps `readModels`, and the commits a store makes through it, revealing with the
    * factory's keys, as another node does.
    */
  def committing(
      factory: Backend.Factory[Task],
      readModels: List[Backend.ReadModel]
  ): Resource[Task, (Backend[Task], Commits[Task])] =
    (factory.keys, factory.open(readModels)).mapN: (keys, backend) =>
      (backend, Commits(backend, readModels, Encryption.reveal(keys)))

  /** What every append the store commits keeps, over a backend it acquired: positions in commit order, its condition
    * and unique ids.
    */
  def appends(database: Database): Spec[Any, Throwable] =
    val acquire = Resource
      .eval(database)
      .flatMap(committing(_, readModels = Nil))
    def on(name: String)(body: (Backend[Task], Commits[Task]) => Task[TestResult]) =
      test(name)(acquire.use(body.tupled))

    suite("Appending")(
      on("an append returns increasing positions in order, the last of them the new head"): (backend, commits) =>
        for
          first <- commits.append(NonEmptyList.of(event(1, "A"), event(2, "B")), condition = None)
          second <- commits.append(NonEmptyList.of(event(3, "A")), condition = None)
          head <- backend.head
          positions = List(first, second).flatMap(_.toOption).flatMap(_.positions.toList)
        yield assertTrue(
          positions.size == 3,
          positions.map(_.value) == positions.map(_.value).sorted.distinct,
          positions.headOption.forall(_.value > Position.start.value),
          positions.lastOption.contains(head)
        ),
      on("an unconditional append always appends"): (_, commits) =>
        for
          _ <- commits.append(NonEmptyList.of(event(1, "A")), condition = None)
          appended <- commits.append(NonEmptyList.of(event(2, "A")), condition = None)
        yield assertTrue(appended.isRight),
      on("a conditional append appends when nothing it selects came after its position"): (backend, commits) =>
        for
          _ <- commits.append(NonEmptyList.of(event(1, "A", red)), condition = None)
          head <- backend.head
          // Selected, but not after the head; after the head, but not selected
          _ <- commits.append(NonEmptyList.of(event(2, "B", red), event(3, "A", blue)), condition = None)
          appended <- commits.append(
            NonEmptyList.of(event(4, "A")),
            Some(AppendCondition(query(item("A")(red)), head))
          )
        yield assertTrue(appended.isRight),
      on("read, then a foreign append, then a conditional append: the conditional one conflicts and appends nothing"):
        (backend, commits) =>
          val selected = query(item("A")(red))
          for
            head <- backend.head
            _ <- backend.read(selected, Position.start, head).compile.toList
            _ <- commits.append(NonEmptyList.of(event(1, "A", red)), condition = None)
            before <- backend.head
            appended <- commits.append(NonEmptyList.of(event(2, "B")), Some(AppendCondition(selected, head)))
            after <- backend.head
          yield assertTrue(appended == Left(Backend.Conflict), before == after)
      ,
      test("of a decision on A and one on A + B, appended at once, exactly one succeeds"):
        // Overlapping, unequal boundaries: each appends an event the other's condition selects
        val onA = AppendCondition(query(item("A")()), Position.start)
        val onAB = AppendCondition(query(item("A")(), item("B")()), Position.start)
        val race = acquire.use: (backend, commits) =>
          for
            results <- commits
              .append(NonEmptyList.of(event(1, "A")), Some(onA))
              .zipPar(commits.append(NonEmptyList.of(event(2, "A"), event(3, "B")), Some(onAB)))
            head <- backend.head
            stored <- backend.read(Query.All, Position.start, head).compile.toList
          yield (List(results._1, results._2).count(_.isRight), stored.size)
        ZIO
          .foreach(List.range(0, 100))(_ => race)
          .map(runs => assertTrue(runs.forall((succeeded, stored) => succeeded == 1 && (stored == 1 || stored == 2))))
      ,
      on("each event keeps the version it was appended at, and a query selects every version"): (backend, commits) =>
        val events = NonEmptyList.of(event(1, "A", red).copy(version = 1), event(2, "A", red).copy(version = 3))
        for
          appended <- commits.append(events, condition = None)
          head <- backend.head
          selected <- backend.read(query(item("A")(red)), Position.start, head).compile.toList
          // After the event at version 1, the one at version 3 is what a condition selects
          first = appended.toOption.fold(Position.start)(_.positions.head)
          conflicting <- commits.append(
            NonEmptyList.of(event(3, "B")),
            Some(AppendCondition(query(item("A")(red)), first))
          )
        yield assertTrue(
          selected.map(event => (event.id, event.version)) == List(UUID(0, 1) -> 1, UUID(0, 2) -> 3),
          conflicting == Left(Backend.Conflict)
        )
      ,
      on("an id that is stored already is a defect, and nothing is appended"): (backend, commits) =>
        for
          _ <- commits.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- commits.append(NonEmptyList.of(event(2, "A"), event(1, "A")), condition = None).exit
          head <- backend.head
          stored <- backend.read(Query.All, Position.start, head).compile.toList
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), stored.size == 1),
      on("an id that is stored already is a defect even when the condition selects an event"): (_, commits) =>
        for
          _ <- commits.append(NonEmptyList.of(event(1, "A")), condition = None)
          failed <- commits
            .append(
              NonEmptyList.of(event(1, "A")),
              Some(AppendCondition(query(item("A")()), Position.start))
            )
            .exit
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1)))),
      on("an id repeated within one append is a defect, and nothing is appended"): (backend, commits) =>
        for
          failed <- commits.append(NonEmptyList.of(event(1, "A"), event(1, "B")), condition = None).exit
          head <- backend.head
        yield assertTrue(failed == Exit.fail(Defect.DuplicateId(UUID(0, 1))), head == Position.start)
    )

  /** The swaps every runner that isn't a read model version takes alike, on the runner `notify`, beside the runner
    * `translate` of the same kind.
    */
  def swapping(
      on: String => (Backend[Task] => Task[TestResult]) => Spec[Any, Throwable],
      kind: String,
      notify: RunnerId,
      translate: RunnerId
  ): Spec[Any, Throwable] =
    suite(s"A swap on $kind")(
      on("a swap from no checkpoint inserts a registration only if there is none"): backend =>
        for
          inserted <- backend.swap(notify, from = None, Some(Backend.Registration(Position(2), failure = None)))
          again <- backend.swap(notify, from = None, Some(Backend.Registration(Position(5), failure = None)))
          registry <- backend.registry
        yield assertTrue(
          inserted,
          !again,
          registry == Map(notify -> Backend.Registration(Position(2), failure = None))
        ),
      on("a swap from a stale checkpoint writes nothing, and one from the stored checkpoint moves it"): backend =>
        for
          _ <- backend.swap(notify, from = None, Some(Backend.Registration(Position(2), failure = None)))
          stale <- backend.swap(notify, Some(registered(Position(1))), Some(registered(Position(3))))
          unknown <- backend.swap(translate, Some(registered(Position(2))), Some(registered(Position(3))))
          kept <- backend.registry
          moved <- backend.swap(notify, Some(registered(Position(2))), Some(registered(Position(3))))
          registry <- backend.registry
        yield assertTrue(
          !stale,
          !unknown,
          kept == Map(notify -> Backend.Registration(Position(2), failure = None)),
          moved,
          registry == Map(notify -> Backend.Registration(Position(3), failure = None))
        ),
      on("a swap to no registration deletes it, only from the stored checkpoint"): backend =>
        for
          _ <- backend.swap(notify, from = None, Some(Backend.Registration(Position(2), failure = None)))
          _ <- backend.swap(translate, from = None, Some(Backend.Registration(Position.start, failure = None)))
          stale <- backend.swap(notify, Some(registered(Position(1))), next = None)
          deleted <- backend.swap(notify, Some(registered(Position(2))), next = None)
          registry <- backend.registry
          reinserted <- backend.swap(notify, from = None, Some(Backend.Registration(Position(4), failure = None)))
          again <- backend.registry
        yield assertTrue(
          !stale,
          deleted,
          registry == Map(translate -> Backend.Registration(Position.start, failure = None)),
          reinserted,
          again.get(notify) == Some(Backend.Registration(Position(4), failure = None))
        ),
      on("a swap from no checkpoint to no registration holds only while there is none, and writes nothing"): backend =>
        for
          absent <- backend.swap(notify, from = None, next = None)
          _ <- backend.swap(notify, from = None, Some(Backend.Registration(Position(2), failure = None)))
          present <- backend.swap(notify, from = None, next = None)
          registry <- backend.registry
        yield assertTrue(
          absent,
          !present,
          registry == Map(notify -> Backend.Registration(Position(2), failure = None))
        ),
      on("a swap records a failure and a pause and clears them without moving the checkpoint"): backend =>
        val failed = registered(Position(2), Some(Backend.Failure(Position(3), "java.lang.IllegalStateException")))
        val until = Instant.parse("2027-01-01T12:00:00.123456Z")
        val paused = registered(Position(2)).copy(pause = Some(Backend.Pause(until, refusals = 3)))
        val both = failed.copy(pause = paused.pause)
        // From each one to the next
        val changes =
          List(registered(Position(2)), failed, registered(Position(2)), paused, both, paused, registered(Position(5)))
        for
          _ <- backend.swap(notify, from = None, changes.headOption)
          stored <- changes
            .zip(changes.drop(1))
            .traverse: (from, next) =>
              (backend.swap(notify, Some(from), Some(next)), backend.registry.map(_.get(notify))).tupled
        yield assertTrue(stored == changes.drop(1).map(next => (true, Some(next))))
      ,
      on("a swap from a registration that changed since writes nothing, whatever of it changed"): backend =>
        val failure = Backend.Failure(Position(3), "java.lang.IllegalStateException")
        val pause = Backend.Pause(Instant.parse("2027-01-01T12:00:00Z"), refusals = 1)
        val stored = Backend.Registration(Position(2), Some(failure), Some(pause))
        val stale = List(
          stored.copy(checkpoint = Position(1)),
          stored.copy(failure = None),
          stored.copy(failure = Some(failure.copy(position = Position(4)))),
          stored.copy(failure = Some(failure.copy(exception = "java.lang.ArithmeticException"))),
          stored.copy(pause = None),
          stored.copy(pause = Some(pause.copy(until = pause.until.plusMillis(1)))),
          stored.copy(pause = Some(pause.copy(refusals = 2)))
        )
        for
          _ <- backend.swap(notify, from = None, Some(stored))
          moved <- stale.traverse(from => backend.swap(notify, Some(from), Some(registered(Position(5)))))
          deleted <- stale.traverse(from => backend.swap(notify, Some(from), next = None))
          registry <- backend.registry
        yield assertTrue((moved ++ deleted).forall(!_), registry == Map(notify -> stored))
    )

  def scenarios(database: Database): Spec[Any, Throwable] =
    import LibraryScenarios.library
    val runner = StoreRunner(library, store(database, library))
    val greetings = StoreRunner(Greetings.model, store(database, Greetings.model))
    suite("The fixture library on a store")(
      (LibraryScenarios.commands.map(scenario =>
        test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ) ++ Greetings.commands.map(scenario =>
        test(scenario.title)(greetings.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ))*
    )

  def constraints(database: Database): Spec[Any, Throwable] =
    val lockers = StoreRunner(Lockers.model, store(database, Lockers.model))
    val staff = StoreRunner(Staff.model, store(database, Staff.model))
    suite("The fixture's constraints on a store")(
      (LockerScenarios.commands.map(scenario =>
        test(scenario.title)(lockers.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ) ++ StaffScenarios.commands.map(scenario =>
        test(scenario.title)(staff.run(scenario).map(result => assertTrue(result == Result.Passed)))
      ))*
    )

  def readModels(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*
    def on(name: String)(body: Store[Task, Inventory.model.type] => Task[TestResult]) =
      test(name)(store(database, Inventory.model).use(body))

    suite("Inline read models")(
      on("a command's events are in the rows of every inline read model when execute returns"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), shelfBuilt(ShelfBuilt(back, 4)))
          moved <- store.execute(Inventory.limitedMove)(Move(BookId("1"), front, back), author)
          atFront <- store.get(ShelfMentions, front)
          atBack <- store.get(ShelfMentions, back)
          moves <- store.get(AllMoves)
        yield assertTrue(moved.isRight, atFront == 2, atBack == 2, moves == 1),
      on("a row no event was folded into holds the projection's initial state"): store =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          attic <- store.get(ShelfMentions, ShelfId("attic"))
          moves <- store.get(AllMoves)
        yield assertTrue(attic == 0, moves == 0),
      on("a decision reads a global projection, folded from every event it handles"): store =>
        val moving = Move(BookId("1"), front, back)
        for
          first <- store.execute(Inventory.limitedMove)(moving, author)
          second <- store.execute(Inventory.limitedMove)(moving.copy(from = back, to = front), author)
          third <- store.execute(Inventory.limitedMove)(moving, author)
          moves <- store.get(AllMoves)
        yield assertTrue(first.isRight, second.isRight, third == Left(TooManyMoves), moves == 2)
      ,
      on("a failing fold rolls the whole append back, as a defect naming the version and the position"): store =>
        val moving = Move(BookId("2"), front, back)
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          // The last event divides by a capacity of zero, so the ones before it are rolled back with it
          failed <- store
            .seed(author)(bookMoved(BookMoved(BookId("1"), back, front)), shelfBuilt(ShelfBuilt(attic, 0)))
            .exit
          atBack <- store.get(ShelfMentions, back)
          density <- store.get(ShelfDensity, front)
          // The decision folds the event store itself: two more moves are allowed only if the first one is gone
          first <- store.execute(Inventory.limitedMove)(moving, author)
          second <- store.execute(Inventory.limitedMove)(moving, author)
          after <- store.get(ShelfMentions, back)
        yield assertTrue(
          failed match
            case Exit.Failure(cause) =>
              cause.failureOption.exists:
                case Defect.Unfoldable(id, position, _) => id == ReadModel.Id("Density", 2) && position.value > 0
                case _                                  => false
            case Exit.Success(_) => false
          ,
          atBack == 0,
          density == 25,
          first.isRight,
          second.isRight,
          after == 2
        )
      ,
      test("one append updates read models of any keys, and moves the checkpoint of one it folds into no row"):
        import Returns.{AllReturns, LastShelf, LastShelves, MemberReturns, ShelfReturners, ShelfReturns, bring}
        import Visitors.ada
        deployed(database, Returns.eight): (store, backend, _) =>
          val ids = Store.readModels(Returns.eight).map(_.id)
          for
            // Through the drop box, so nothing is folded for a member
            _ <- store.seed(author)(bring(front, member = None))
            first <- backend.head
            before <- backend.registry
            nobody <- stateOf(backend, MemberReturns.id, "ada")
            _ <- store.seed(author)(bring(front, Some(ada)), bring(back, Some(ada)))
            second <- backend.head
            after <- backend.registry
            atShelves <- store.getAll(ShelfReturns, List(front, back))
            byAda <- store.get(MemberReturns, ada)
            anywhere <- store.get(AllReturns)
            last <- store.get(LastShelf)
            lastOfAda <- store.get(LastShelves, ada)
            visits <- store.get(Visitors.Visited, ada)
            broughtByAda <- store.lookup(ShelfReturners.broughtBy)(ada)
          yield assertTrue(
            ids.map(id => before.get(RunnerId.ReadModel(id)).map(_.checkpoint)).toSet == Set(Some(first)),
            nobody.isEmpty,
            ids.map(id => after.get(RunnerId.ReadModel(id)).map(_.checkpoint)).toSet == Set(Some(second)),
            atShelves == Map(front -> 2, back -> 1),
            byAda == 2,
            anywhere == 3,
            last == Location(back),
            lastOfAda == Location(back),
            visits == Visits(loans = 0, last = Some(Location(back))),
            broughtByAda.map(_.key).toSet == Set(front, back)
          )
      ,
      on("each event folds exactly once into each row it routes to, within one append and across appends"): store =>
        for
          _ <- store.seed(author)(
            shelfBuilt(ShelfBuilt(front, 4)),
            bookMoved(BookMoved(BookId("1"), front, back)),
            bookMoved(BookMoved(BookId("1"), back, front))
          )
          // Within one shelf, the move carries the shelf's tag once
          _ <- store.seed(author)(bookMoved(BookMoved(BookId("2"), front, front)))
          atFront <- store.get(ShelfMentions, front)
          atBack <- store.get(ShelfMentions, back)
          moves <- store.get(AllMoves)
        yield assertTrue(atFront == 4, atBack == 2, moves == 3)
    )

  def lookups(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Visitors.*
    def on(name: String)(body: Store[Task, Visitors.model.type] => Task[TestResult]) =
      test(name)(store(database, Visitors.model).use(body))

    suite("Lookups")(
      on("a list answers every row whose value equals the argument, in the order of their keys"): store =>
        for
          _ <- store.seed(author)(visit(bob, front), visit(ada, back), visit(cleo, front), lend(dora))
          atFront <- store.lookup(Visited.lastAt)(front)
          atBack <- store.lookup(Visited.lastAt)(back)
          atAttic <- store.lookup(Visited.lastAt)(attic)
        yield assertTrue(
          atFront == List(
            (key = bob, state = Visits(0, Some(Location(front)))),
            (key = cleo, state = Visits(0, Some(Location(front))))
          ),
          atBack.map(_.key) == List(ada),
          atAttic.isEmpty
        ),
      on("a value inside an absent Option matches no argument"): store =>
        for
          _ <- store.seed(author)(lend(dora), visit(ada, front))
          lent <- store.lookup(Visited.byLoans)(1)
          atFront <- store.lookup(Visited.lastAt)(front)
        yield assertTrue(lent.map(_.key) == List(dora), atFront.map(_.key) == List(ada)),
      on("a lookup of several filters answers the rows that match all of them"): store =>
        for
          _ <- store.seed(author)(visit(ada, front), visit(bob, front), lend(bob), visit(cleo, back))
          found <- store.lookup(Visited.onlyAt)((front, 1))
          none <- store.lookup(Visited.onlyAt)((back, 1))
        yield assertTrue(found.map(_.key) == Some(bob), none.isEmpty),
      on("a single lookup that finds two rows is a defect"): store =>
        for
          _ <- store.seed(author)(visit(ada, front), visit(bob, front), lend(bob), lend(ada))
          failed <- store.lookup(Visited.onlyAt)((front, 1)).exit
        yield assertTrue(failed == Exit.fail(Defect.Ambiguous(ReadModel.Id("Visiting", 1), "onlyAt"))),
      on("an inline read model's lookups reflect a command's events when execute returns"): store =>
        for
          _ <- store.seed(author)(lend(ada))
          returned <- store.execute(giveBack)(Returned(BookId("1"), back, Some(ada)), author)
          atBack <- store.lookup(Visited.lastAt)(back)
        yield assertTrue(returned.isRight, atBack.map(_.key) == List(ada)),
      on("a range lookup answers the rows whose value lies within the bounds, each bound inclusive or exclusive"):
        store =>
          for
            _ <- store
              .seed(author)(lend(ada), lend(ada), lend(bob), lend(dora), lend(dora), lend(dora), visit(cleo, back))
            halfOpen <- store.lookup(Visited.loansWithin)(Bounds.between(1, 3))
            halfClosed <- store.lookup(Visited.loansWithin)(Bounds(Some(Bound.exclusive(1)), Some(Bound.inclusive(3))))
            unbounded <- store.lookup(Visited.loansWithin)(Bounds())
            none <- store.lookup(Visited.loansWithin)(Bounds.atMost(0))
          yield assertTrue(
            halfOpen.map(_.key) == List(ada, bob),
            halfClosed.map(_.key) == List(ada, dora),
            unbounded.map(_.key) == List(ada, bob, cleo, dora),
            none.map(_.key) == List(cleo)
          )
      ,
      on("a membership lookup answers the rows whose collection holds the argument"): store =>
        for
          _ <- store.seed(author)(
            give(front, ada, bob),
            give(back, bob),
            give(attic, cleo)
          )
          byBob <- store.lookup(Donations.donatedBy)(bob)
          byDora <- store.lookup(Donations.donatedBy)(dora)
        yield assertTrue(byBob.map(_.key) == List(back, front), byDora.isEmpty),
      on("an ordered lookup answers in the order of the value, ties in the order of the keys, both in its direction"):
        store =>
          for
            _ <- store.seed(author)(lend(ada), lend(ada), lend(bob), lend(eve), lend(dora), lend(dora), lend(dora))
            most <- store.lookup(Visited.mostLoans)((), Page(size = 10))
          yield assertTrue(most.rows.map(_.key) == List(dora, ada, eve, bob), most.next.isEmpty)
      ,
      on("rows without a value to order by come last in either direction, in the order of their keys"): store =>
        for
          _ <- store.seed(author)(lend(ada), visit(bob, front), visit(cleo, back), lend(dora), lend(eve))
          ascending <- store.lookup(Visited.byShelf)(())
          descending <- store.lookup(Visited.byShelfDescending)(())
        yield assertTrue(
          ascending.map(_.key) == List(cleo, bob, ada, dora, eve),
          descending.map(_.key) == List(bob, cleo, eve, dora, ada)
        ),
      on("a paged lookup answers one page at a time, each past the cursor of the one before, printed and parsed back"):
        store =>
          for
            _ <- store.seed(author)(lend(ada), lend(ada), lend(bob), lend(eve), lend(dora), lend(dora), lend(dora))
            _ <- store.seed(author)(visit(cleo, back))
            first <- store.lookup(Visited.mostLoans)((), Page(size = 2))
            printed = first.next.map(_.print)
            second <- store.lookup(Visited.mostLoans)((), Page(size = 2, printed.flatMap(Cursor.parse)))
            third <- store.lookup(Visited.mostLoans)((), Page(size = 2, second.next))
          yield assertTrue(
            first.rows.map(_.key) == List(dora, ada),
            second.rows.map(_.key) == List(eve, bob),
            third.rows.map(_.key) == List(cleo),
            third.next.isEmpty
          )
      ,
      on("a lookup of a global read model answers its one row, a page at a time"): store =>
        for
          _ <- store.seed(author)(lend(ada), lend(bob))
          lent <- store.lookup(Tally.lent)(Bounds.atLeast(2), Page(size = 1))
          none <- store.lookup(Tally.lent)(Bounds.atLeast(3), Page(size = 1))
        yield assertTrue(lent == Paged(List((key = (), state = Visits(2, None))), next = None), none.rows.isEmpty),
      on("a cursor that doesn't point into the lookup it is given to is a defect"): store =>
        for
          _ <- store.seed(author)(lend(ada), lend(ada), lend(bob))
          first <- store.lookup(Visited.mostLoans)((), Page(size = 1))
          cursor = first.next
          global <- store.lookup(Tally.lent)(Bounds(), Page(size = 1, cursor)).exit
          keyless <- store.lookup(Visited.mostLoans)((), Page(size = 1, Cursor.parse(""))).exit
          followed <- store.lookup(Visited.mostLoans)((), Page(size = 1, cursor))
        yield assertTrue(
          global == Exit.fail(Defect.ForeignCursor(ReadModel.Id("Tally", 1), "lent")),
          keyless == Exit.fail(Defect.ForeignCursor(ReadModel.Id("Visiting", 1), "mostLoans")),
          followed.rows.map(_.key) == List(bob)
        ),
      on("a page of fewer than one row is a defect"): store =>
        store
          .lookup(Visited.mostLoans)((), Page(size = 0))
          .exit
          .map: failed =>
            assertTrue(failed == Exit.fail(Defect.Unpageable(0))),
      test("date-times range, equal and order chronologically to the microsecond, whatever their fraction digits"):
        import Agreement.*
        def at(item: String, start: Option[String]) =
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, start.map(Instant.parse)))
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("a", Some("2024-01-01T10:00:00Z")),
              at("b", Some("2024-01-01T10:00:00.500Z")),
              // Ties `a` to the microsecond
              at("c", Some("2024-01-01T10:00:00.000000500Z")),
              at("d", Some("2024-01-01T09:59:59.999999999Z")),
              at("e", None),
              at("f", Some("2024-01-01T10:00:00.250Z"))
            )
            first <- store.lookup(Labelled.startAscending)((), Page(size = 2))
            second <- store
              .lookup(Labelled.startAscending)((), Page(size = 2, first.next.map(_.print).flatMap(Cursor.parse)))
            third <- store.lookup(Labelled.startAscending)((), Page(size = 2, second.next))
            descending <- store.lookup(Labelled.startDescending)((), Page(size = 10))
            within <- store.lookup(Labelled.startWithin)(
              Bounds.between(Instant.parse("2024-01-01T10:00:00Z"), Instant.parse("2024-01-01T10:00:00.500Z"))
            )
            above <- store.lookup(Labelled.startWithin)(Bounds.above(Instant.parse("2024-01-01T10:00:00Z")))
            equal <- store.lookup(Labelled.startsAt)(Instant.parse("2024-01-01T10:00:00.000000999Z"))
            incomparable <- store.lookup(Labelled.startsAt)(Instant.parse("+10000-01-01T00:00:00Z")).either
            uncounted <- store.count(Labelled.startsAt)(Instant.parse("+10000-01-01T00:00:00Z")).either
          yield assertTrue(
            keys(first.rows ++ second.rows ++ third.rows) == List("d", "a", "c", "f", "b", "e"),
            third.next.isEmpty,
            keys(descending.rows) == List("b", "f", "c", "a", "d", "e"),
            keys(within) == List("a", "c", "f"),
            keys(above) == List("b", "f"),
            keys(equal) == List("a", "c"),
            incomparable.left.toOption.collect { case refused: Defect.Incomparable => refused.lookup } == Some(
              "startsAt"
            ),
            uncounted.left.toOption == incomparable.left.toOption
          )
      ,
      test("a nearness lookup finds the points within a circle, nearest first, ties in the order of their keys"):
        import Agreement.*
        val berlin = Point(52.520008, 13.404954)
        def at(item: String, place: Option[Point]) =
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, None, place))
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("hamburg", Some(Point(53.551086, 9.993682))),
              at("potsdam", Some(Point(52.390569, 13.064473))),
              at("berlin", Some(berlin)),
              at("munich", Some(Point(48.135125, 11.581981))),
              at("nowhere", None),
              // Ties Berlin
              at("alexanderplatz", Some(berlin))
            )
            within <- store.lookup(Placed.nearby)(Circle(berlin, meters = 300_000))
            around = Circle(berlin, meters = 600_000)
            first <- store.lookup(Placed.nearbySized)((0, around), Page(size = 2))
            second <- store
              .lookup(Placed.nearbySized)((0, around), Page(size = 2, first.next.map(_.print).flatMap(Cursor.parse)))
            third <- store.lookup(Placed.nearbySized)((0, around), Page(size = 2, second.next))
            exactly <- store.lookup(Placed.nearby)(Circle(berlin, meters = 0))
            none <- store.lookup(Placed.nearby)(Circle(berlin, meters = -1))
            everywhere <- store.lookup(Placed.nearby)(Circle(Point(-52.520008, -166.595046), meters = 30_000_000))
          yield assertTrue(
            keys(within) == List("alexanderplatz", "berlin", "potsdam", "hamburg"),
            keys(first.rows ++ second.rows ++ third.rows) ==
              List("alexanderplatz", "berlin", "potsdam", "hamburg", "munich"),
            third.next.isEmpty,
            keys(exactly) == List("alexanderplatz", "berlin"),
            none.isEmpty,
            keys(everywhere).toSet == Set("alexanderplatz", "berlin", "potsdam", "hamburg", "munich"),
            keys(everywhere).takeRight(2) == List("alexanderplatz", "berlin")
          )
      ,
      test("an overlap lookup finds the spans that overlap the bounds, and an empty span or empty bounds none"):
        import Agreement.*
        def at(item: String, from: String, until: String) =
          val slot = Slot(Instant.parse(s"2024-01-01T$from"), Instant.parse(s"2024-01-01T$until"))
          labelled(Label(item, None, 0, Nil, flagged = false, Nil, None, None, Some(slot)))
        def time(at: String) = Instant.parse(s"2024-01-01T$at")
        def keys(rows: List[Lookup.Row[String, Labels]]) = rows.map(_.key)
        store(database, Agreement.model).use: store =>
          for
            _ <- store.seed(())(
              at("morning", "09:00:00Z", "10:00:00Z"),
              at("late", "09:30:00Z", "11:00:00Z"),
              at("empty", "10:00:00Z", "10:00:00Z"),
              at("inverted", "11:00:00Z", "10:00:00Z"),
              // Empty once truncated to the microsecond
              at("instant", "10:00:00.000000100Z", "10:00:00.000000900Z")
            )
            during <- store.lookup(Placed.during)(Bounds.at(time("09:45:00Z")))
            ending <- store.lookup(Placed.during)(Bounds.at(time("10:00:00Z")))
            after <- store.lookup(Placed.during)(Bounds(lower = Some(Bound.exclusive(time("10:00:00Z")))))
            before <- store.lookup(Placed.during)(Bounds.below(time("09:00:00Z")))
            starting <- store.lookup(Placed.during)(Bounds.atMost(time("09:00:00Z")))
            backwards <- store.lookup(Placed.during)(
              Bounds(Some(Bound.inclusive(time("10:30:00Z"))), Some(Bound.inclusive(time("10:00:00Z"))))
            )
            nothing <- store.lookup(Placed.during)(Bounds.between(time("09:45:00Z"), time("09:45:00Z")))
            always <- store.lookup(Placed.during)(Bounds())
            paged <- store.lookup(Placed.duringByStart)((0, Bounds()), Page(size = 1))
            incomparable <- store.lookup(Placed.during)(Bounds.at(Instant.parse("+10000-01-01T00:00:00Z"))).either
            uncounted <- store.count(Placed.during)(Bounds.at(Instant.parse("+10000-01-01T00:00:00Z"))).either
          yield assertTrue(
            keys(during) == List("late", "morning"),
            keys(ending) == List("late"),
            keys(after) == List("late"),
            before.isEmpty,
            keys(starting) == List("morning"),
            backwards.isEmpty,
            nothing.isEmpty,
            keys(always) == List("late", "morning"),
            keys(paged.rows) == List("late"),
            incomparable.left.toOption.collect { case refused: Defect.Incomparable => refused.lookup } == Some(
              "during"
            ),
            uncounted.left.toOption == incomparable.left.toOption
          )
      ,
      test("a read model that ranges over or orders by a value that isn't a scalar refuses to start"):
        database.flatMap: factory =>
          Store[Task](Visitors.unorderable, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Unorderable(ReadModel.Id("Visiting", 1), "byPlace", List("last"))))
      ,
      test("a read model whose columns can't be named apart, not in 63 bytes, or not at all, refuses to start"):
        import Defect.Unnameable.Reason
        database.flatMap: factory =>
          for
            shared <- Store[Task](Visitors.Unnameable.shared, factory).use_.exit
            long <- Store[Task](Visitors.Unnameable.long, factory).use_.exit
            root <- Store[Task](Visitors.Unnameable.root, factory).use_.exit
          yield assertTrue(
            shared == Exit.fail(
              Defect.Unnameable(ReadModel.Id("Places", 1), "shelf", Reason.Taken(ReadModel.Id("Places", 1)))
            ),
            root == Exit.fail(Defect.Unnameable(ReadModel.Id("Loans", 1), "", Reason.Empty)),
            long == Exit.fail(
              Defect.Unnameable(ReadModel.Id("Visiting", 1), "visiting_v1_lookup_" + "by_loans" * 6, Reason.TooLong)
            )
          )
      ,
      test("read models whose tables, views or indexes share a name or exceed 63 bytes refuse to start"):
        import Defect.Unnameable.Reason
        database.flatMap: factory =>
          for
            colliding <- Store[Task](Visitors.Unnameable.colliding, factory).use_.exit
            snaked <- Store[Task](Visitors.Unnameable.snaked, factory).use_.exit
            tall <- Store[Task](Visitors.Unnameable.tall, factory).use_.exit
          yield assertTrue(
            colliding == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("VisitingV1", 1),
                "view_visiting_v1",
                Reason.Taken(ReadModel.Id("ViewVisiting", 1))
              )
            ),
            snaked == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("Visiting", 1),
                "visiting_v1_lookup_by_shelf",
                Reason.Taken(ReadModel.Id("Visiting", 1))
              )
            ),
            tall == Exit.fail(
              Defect.Unnameable(
                ReadModel.Id("Visiting" * 7, 1),
                "view_" + List.fill(7)("visiting").mkString("_"),
                Reason.TooLong
              )
            )
          )
      ,
      test("read models named after Grimm's own tables start and serve"):
        database.flatMap: factory =>
          Store[Task](Visitors.Unnameable.internal, factory)
            .use(store => store.seed(author)(lend(ada)) *> store.get(Visitors.Unnameable.EventLoans, ada))
            .map(loans => assertTrue(loans == 1))
      ,
      test("a read model with two filters that read one path through different schemas refuses to start"):
        database.flatMap: factory =>
          Store[Task](Visitors.Unnameable.conflicting, factory).use_.exit.map: refused =>
            assertTrue(refused == Exit.fail(Defect.Conflicting(ReadModel.Id("Visiting", 1), List("last"))))
      ,
      test("a read model that reads one path as a point and as a value, or as two different spans, refuses to start"):
        database.flatMap: factory =>
          for
            point <- Store[Task](Kinds.pointAndValue, factory).use_.exit
            spans <- Store[Task](Kinds.swapped, factory).use_.exit
          yield assertTrue(
            point == Exit.fail(Defect.Conflicting(ReadModel.Id("Labelling", 1), List("place"))),
            spans == Exit.fail(Defect.Conflicting(ReadModel.Id("Labelling", 1), List("slot")))
          )
      ,
      test("a changed lookup without a version bump refuses to start"):
        database.flatMap: factory =>
          for
            _ <- Store[Task](Visitors.model, factory).use(_.seed(author)(visit(ada, front)))
            refused <- Store[Task](Visitors.relooked, factory).use_.exit
          yield assertTrue(refused == Exit.fail(Defect.Unversioned(NonEmptyList.one(ReadModel.Id("Visiting", 1)))))
    )

  def versions(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*
    import Inventory.Versions.*

    /** The versions of the read model `name` stored in the database `factory` opens, and whether each is current. */
    def stored(factory: Backend.Factory[Task], name: String): Task[List[(ReadModel.Id, Boolean)]] =
      factory.backend.use(_.versions).map(_.filter(_.id.name == name).map(version => version.id -> version.current))

    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Read model versions")(
      on("a read model whose declaration changed without a version bump refuses to start, and its rows stay"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            refused <- Store[Task](unbumped, factory).use_.exit
            mentions <- Store[Task](Inventory.model, factory).use(_.get(ShelfMentions, front))
          yield assertTrue(
            refused == Exit.fail(Defect.Unversioned(NonEmptyList.one(ReadModel.Id("Mentions", 1)))),
            mentions == 1
          )
      ,
      on("a version bump builds the new version from the start before the store serves, and drops the old one"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use:
              _.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
            (atFront, atBack) <- Store[Task](bumped, factory).use: store =>
              store.get(TenfoldMentions, front) <*> store.get(TenfoldMentions, back)
            versions <- stored(factory, "Mentions")
          yield assertTrue(atFront == 20, atBack == 10, versions == List(ReadModel.Id("Mentions", 2) -> true))
      ,
      on("a rollback to a lower version rebuilds it, with the events appended while the higher one was current"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            _ <- Store[Task](bumped, factory).use(_.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))))
            (atFront, atBack) <- Store[Task](Inventory.model, factory).use: store =>
              store.get(ShelfMentions, front) <*> store.get(ShelfMentions, back)
            versions <- stored(factory, "Mentions")
          yield assertTrue(atFront == 2, atBack == 1, versions == List(ReadModel.Id("Mentions", 1) -> true))
      ,
      on("a stored version left behind while it wasn't declared is caught up to the head before the store serves"):
        factory =>
          for
            _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
            _ <- Store[Task](undeclared, factory).use(_.seed(author)(bookMoved(BookMoved(BookId("1"), front, back))))
            (atFront, atBack) <- Store[Task](Inventory.model, factory).use: store =>
              store.get(ShelfMentions, front) <*> store.get(ShelfMentions, back)
          yield assertTrue(atFront == 2, atBack == 1)
      ,
      on("a stored read model the event model doesn't declare is reported, and kept as it is"): factory =>
        for
          _ <- Store[Task](Inventory.model, factory).use(_.seed(author)(shelfBuilt(ShelfBuilt(front, 4))))
          signals <- Ref.make(List.empty[Signal])
          _ <- Store[Task](undeclared, factory, signals = signal => signals.update(_ :+ signal)).use_
          reported <- signals.get
          versions <- stored(factory, "Mentions")
        yield assertTrue(
          reported.contains(Signal.Startup.Undeclared(ReadModel.Id("Mentions", 1))),
          versions == List(ReadModel.Id("Mentions", 1) -> true)
        ),
      on("acquiring reports that it took the store over, and each version it made current, but no other"): factory =>
        for
          signals <- Ref.make(List.empty[Signal])
          record = (signal: Signal) => signals.update(_ :+ signal)
          _ <- Store[Task](Inventory.model, factory, signals = record).use_
          first <- signals.getAndSet(Nil)
          _ <- Store[Task](bumped, factory, signals = record).use_
          second <- signals.get
        yield assertTrue(
          first.headOption == Some(Signal.Startup.TakenOver(tenure = TenureNumber(1), vacated = true)),
          first.drop(1).toSet == Set(ReadModel.Id("Mentions", 1), ReadModel.Id("Moves", 1), ReadModel.Id("Density", 2))
            .map(Signal.Startup.Built(_)),
          second == List(
            Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true),
            Signal.Startup.Built(ReadModel.Id("Mentions", 2))
          )
        ),
      on("a signal handler that fails doesn't fail acquiring"): factory =>
        Store[Task](Inventory.model, factory, signals = _ => ZIO.fail(new IllegalStateException("handler")))
          .use(_.get(AllMoves))
          .map(moves => assertTrue(moves == 0))
    )

  /** The checkpoint of the read model version `id`, as `backend`'s registry holds it. */
  def checkpointOf(backend: Backend[Task], id: ReadModel.Id): Task[Option[Position]] =
    backend.registry.map(_.get(RunnerId.ReadModel(id)).map(_.checkpoint))

  /** The state of the row of the read model version `id` at `key`, as `backend` stores it, if there is one. */
  def stateOf(backend: Backend[Task], id: ReadModel.Id, key: String*): Task[Option[Json]] =
    backend.rows(id, List(key.toList)).map(_.headOption.map(_.state))

  /** A store of `model` over a fresh database, and a backend of its read models over the same database, changed by
    * `change`, with the commits a store makes through it, as another node's: the store writes events as the application
    * does, and the backend and its commits are what the test drives.
    */
  def deployed[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](
      database: Database,
      model: X,
      change: Backend[Task] => Backend[Task] = identity
  )(
      body: (Store[Task, X], Backend[Task], Commits[Task]) => Task[TestResult]
  ): Task[TestResult] =
    database.flatMap: factory =>
      val store: Resource[Task, Store[Task, X]] = Store[Task](model, factory)
      (store, committing(factory.map(change), Store.readModels(model))).tupled.use:
        case (store, (backend, commits)) => body(store, backend, commits)

  def catchUps(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Deliveries.*

    def on(name: String)(
        body: (Store[Task, Deliveries.model.type], Backend[Task], Commits[Task]) => Task[TestResult]
    ) =
      test(name)(deployed(database, Deliveries.model)(body))

    /** The position of every event stored, in order. */
    def positions(backend: Backend[Task]): Task[List[Position]] =
      backend.head.flatMap(head => backend.read(Query.All, Position.start, head).map(_.position).compile.toList)

    // Far from the live clock and the test clock alike, so a backend that reads either judges the runner lock at the
    // wrong time
    val start = Instant.parse("2000-01-01T00:00:00Z")

    /** The instant `seconds` after `start`. */
    def at(seconds: Long): Instant = start.plusSeconds(seconds)

    suite("Async read models")(
      on("an append leaves an async read model as it was, and a catch-up folds it and moves its checkpoint along"):
        (store, backend, commits) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)), bookMoved(BookMoved(BookId("1"), front, back)))
            head <- backend.head
            before <- stateOf(backend, Mentions.id, "front")
            caughtUp <- commits.catchUp(mentions, Position.start, head, maxBatch = 10)
            atFront <- stateOf(backend, Mentions.id, "front")
            atBack <- stateOf(backend, Mentions.id, "back")
            checkpoint <- checkpointOf(backend, Mentions.id)
          yield assertTrue(
            before.isEmpty,
            caughtUp.contains(head),
            atFront.contains(Json.fromInt(2)),
            atBack.contains(Json.fromInt(1)),
            checkpoint.contains(head)
          )
      ,
      on("a catch-up folds at most its batch of events, and moves its checkpoint to the last of them"):
        (store, backend, commits) =>
          for
            _ <- store.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              shelfBuilt(ShelfBuilt(back, 4)),
              bookMoved(BookMoved(BookId("1"), front, back))
            )
            stored <- positions(backend)
            head <- backend.head
            first <- commits.catchUp(mentions, Position.start, head, maxBatch = 2)
            halfway <- stateOf(backend, Mentions.id, "front")
            second <- first.traverse(commits.catchUp(mentions, _, head, maxBatch = 2))
            atFront <- stateOf(backend, Mentions.id, "front")
            atBack <- stateOf(backend, Mentions.id, "back")
          yield assertTrue(
            first == stored.lift(1),
            halfway.contains(Json.fromInt(1)),
            second.flatten.contains(head),
            atFront.contains(Json.fromInt(2)),
            atBack.contains(Json.fromInt(2))
          )
      ,
      on("a catch-up moves its checkpoint to where it was asked to, even if it handles nothing up to there"):
        (store, backend, commits) =>
          for
            _ <- store.seed(author)(joined(Joined(MemberId("ada"))))
            head <- backend.head
            caughtUp <- commits.catchUp(mentions, Position.start, head, maxBatch = 10)
            checkpoint <- checkpointOf(backend, Mentions.id)
          yield assertTrue(head.value > Position.start.value, caughtUp.contains(head), checkpoint.contains(head))
      ,
      on("a catch-up from a checkpoint that moved since folds nothing and leaves the checkpoint where it is"):
        (store, backend, commits) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            first <- backend.head
            _ <- commits.catchUp(mentions, Position.start, first, maxBatch = 10)
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            head <- backend.head
            // A node that read the checkpoint before the first catch-up, and only now gets to fold
            stale <- commits.catchUp(mentions, Position.start, head, maxBatch = 10)
            atFront <- stateOf(backend, Mentions.id, "front")
            checkpoint <- checkpointOf(backend, Mentions.id)
          yield assertTrue(stale.isEmpty, atFront.contains(Json.fromInt(1)), checkpoint.contains(first))
      ,
      on("a catch-up past the head is a defect, and moves nothing"): (store, backend, commits) =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          head <- backend.head
          beyond = Position(head.value + 1000)
          refused <- commits.catchUp(mentions, Position.start, beyond, maxBatch = 10).exit
          checkpoint <- checkpointOf(backend, Mentions.id)
        yield assertTrue(refused == Exit.fail(Defect.BeyondHead(beyond, head)), checkpoint.contains(Position.start)),
      on("a catch-up of a batch below one event is refused, and moves nothing"): (store, backend, commits) =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          head <- backend.head
          refused <- commits.catchUp(mentions, Position.start, head, maxBatch = 0).either
          checkpoint <- checkpointOf(backend, Mentions.id)
        yield assertTrue(
          refused.left.exists { case _: IllegalArgumentException => true; case _ => false },
          checkpoint.contains(Position.start)
        ),
      on("a catch-up of a version that isn't registered writes nothing and returns nothing"):
        (store, backend, commits) =>
          // Weighted handles the shelves Deliveries' store writes, but no store of it registered its version
          val weights = Weights()
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            head <- backend.head
            caughtUp <- commits.catchUp(weights.backend, Position.start, head, maxBatch = 10)
            atFront <- stateOf(backend, weights.Weighted.id, "front")
            registry <- backend.registry
            versions <- backend.versions
          yield assertTrue(
            caughtUp.isEmpty,
            atFront.isEmpty,
            !registry.contains(RunnerId.ReadModel(weights.Weighted.id)),
            !versions.exists(_.id == weights.Weighted.id)
          )
      ,
      on("settling catches every async read model up to the head"): (store, _, _) =>
        for
          _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
          _ <- store.execute(Inventory.limitedMove)(Move(BookId("1"), front, back), author).accepted
          before <- store.get(Mentions, front)
          _ <- store.settle
          atFront <- store.get(Mentions, front)
          moves <- store.get(AllMoves)
        yield assertTrue(before == 0, atFront == 2, moves == 1),
      test("a failure recorded for a version is visible from every node, and its next advance clears it"):
        database.flatMap: factory =>
          val node = committing(factory, Store.readModels(Deliveries.model))
          (Store[Task](Deliveries.model, factory), node, node).tupled.use:
            case (store, (failing, commits), (other, _)) =>
              val failure = other.registry.map(_.get(RunnerId.ReadModel(Mentions.id)).flatMap(_.failure))
              for
                _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
                head <- failing.head
                failed = Backend.Failure(head, "java.lang.ArithmeticException")
                _ <- failing.swap(
                  RunnerId.ReadModel(Mentions.id),
                  Some(registered(Position.start)),
                  Some(registered(Position.start, Some(failed)))
                )
                recorded <- failure
                _ <- commits.catchUp(mentions, Position.start, head, maxBatch = 10)
                cleared <- failure
              yield assertTrue(recorded == Some(failed), cleared.isEmpty)
      ,
      on("a failure recorded from a checkpoint a catch-up moved since is lost, and the checkpoint stays moved"):
        (store, backend, commits) =>
          for
            _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
            head <- backend.head
            _ <- commits.catchUp(mentions, Position.start, head, maxBatch = 10)
            // A runner that read the checkpoint before the catch-up, and only now records its failure
            recorded <- backend.swap(
              RunnerId.ReadModel(Mentions.id),
              Some(registered(Position.start)),
              Some(registered(Position.start, Some(Backend.Failure(head, "java.lang.ArithmeticException"))))
            )
            registry <- backend.registry
          yield assertTrue(
            !recorded,
            registry.get(RunnerId.ReadModel(Mentions.id)) == Some(Backend.Registration(head, failure = None))
          )
      ,
      test("a rebuild folds the events appended while it folded its rows up to a head, holding the store-wide lock"):
        val weights = Weights()
        Ref
          .make[Task[Unit]](ZIO.unit)
          .flatMap: racing =>
            deployed(database, weights.model, BeforeAppend(_, racing.getAndSet(ZIO.unit).flatten)):
              (store, backend, commits) =>
                for
                  _ <- store.seed(author)(shelfBuilt(ShelfBuilt(front, 4)))
                  // Appended after the head the rebuild folds up to, right before it takes the lock for the rest
                  _ <- racing.set(store.seed(author)(bookMoved(BookMoved(BookId("1"), back, front))))
                  _ <- commits.rebuild(weights.backend, NonEmptyList.one(List("front")))
                  atFront <- stateOf(backend, weights.Weighted.id, "front")
                  atBack <- stateOf(backend, weights.Weighted.id, "back")
                yield assertTrue(atFront.contains(Json.fromInt(2)), atBack.isEmpty)
      ,
      test("a rebuild folds its rows again from the start, and a lagging catch-up folds none of their events twice"):
        val weights = Weights()
        deployed(database, weights.model): (store, backend, commits) =>
          for
            _ <- store.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              shelfBuilt(ShelfBuilt(back, 4)),
              bookMoved(BookMoved(BookId("1"), front, back))
            )
            head <- backend.head
            // Lags behind after the first event, which it folded at the old weight
            lagging <- commits.catchUp(weights.backend, Position.start, head, maxBatch = 1)
            _ <- ZIO.succeed(weights.weight.set(10))
            _ <- commits.rebuild(weights.backend, NonEmptyList.one(List("front")))
            rebuilt <- stateOf(backend, weights.Weighted.id, "front")
            _ <- lagging.traverse(commits.catchUp(weights.backend, _, head, maxBatch = 10))
            atFront <- stateOf(backend, weights.Weighted.id, "front")
            atBack <- stateOf(backend, weights.Weighted.id, "back")
            checkpoint <- checkpointOf(backend, weights.Weighted.id)
          yield assertTrue(
            rebuilt.contains(Json.fromInt(20)),
            atFront.contains(Json.fromInt(20)),
            atBack.contains(Json.fromInt(20)),
            checkpoint.contains(head)
          )
      ,
      test("one node at a time holds the runner lock, and another takes it once its holder releases it or it expires") {
        val (ada, bob) = (UUID(1, 1), UUID(1, 2))
        Resource
          .eval(database)
          .flatMap(_.backend)
          .use: backend =>
            for
              first <- backend.takeRunnerLock(ada, at(0), 1.minute)
              standby <- backend.takeRunnerLock(bob, at(30), 1.minute)
              renewed <- backend.takeRunnerLock(ada, at(30), 1.minute)
              // Past the first lease, but not the renewed one
              outlasted <- backend.takeRunnerLock(bob, at(61), 1.minute)
              _ <- backend.releaseRunnerLock(ada)
              released <- backend.takeRunnerLock(bob, at(61), 1.minute)
              // The lease holds up to its very expiry
              held <- backend.takeRunnerLock(ada, at(121), 1.minute)
              expired <- backend.takeRunnerLock(ada, at(122), 1.minute)
              lost <- backend.takeRunnerLock(bob, at(122), 1.minute)
            yield assertTrue(first, !standby, renewed, !outlasted, released, !held, expired, !lost)
      },
      test("the runner lock's holder is the node that took it, until it releases it or its lease expires") {
        val (ada, bob) = (UUID(1, 1), UUID(1, 2))
        Resource
          .eval(database)
          .flatMap(_.backend)
          .use: backend =>
            for
              nobody <- backend.runnerLockHolder(at(0))
              _ <- backend.takeRunnerLock(ada, at(0), 1.minute)
              _ <- backend.takeRunnerLock(bob, at(0), 1.minute)
              taken <- backend.runnerLockHolder(at(0))
              // The lease holds up to its very expiry
              expiring <- backend.runnerLockHolder(at(60))
              expired <- backend.runnerLockHolder(at(61))
              _ <- backend.takeRunnerLock(bob, at(61), 1.minute)
              takenOver <- backend.runnerLockHolder(at(61))
              _ <- backend.releaseRunnerLock(bob)
              released <- backend.runnerLockHolder(at(61))
            yield assertTrue(
              nobody.isEmpty,
              taken.contains(ada),
              expiring.contains(ada),
              expired.isEmpty,
              takenOver.contains(bob),
              released.isEmpty
            )
      }
    )

  extension [E, A](result: Task[Either[E, A]])
    /** The accepted outcome of a command, or a failure naming what it was instead. */
    def accepted: Task[A] =
      result.flatMap(result => ZIO.fromEither(result.left.map(rejection => IllegalStateException(s"$rejection"))))

  /** A handler that records every signal it receives, and what it recorded so far, in order. */
  val recording: Task[(Signal => Task[Unit], Task[List[Signal]])] =
    Ref.make(List.empty[Signal]).map(signals => (signal => signals.update(_ :+ signal), signals.get))

  /** A handler that records the node in `taken` once it takes the runner lock, and when it did. */
  def takingAt(taken: Ref[Option[(UUID, Instant)]]): Signal => Task[Unit] =
    case Signal.Runner.LockTaken(node) => Clock.instant.flatMap(at => taken.set(Some(node -> at)))
    case _                             => ZIO.unit

  def signals(database: Database): Spec[Any, Throwable] =
    import io.taig.grimm.Fixture.*
    import Inventory.*

    val move = Move(BookId("1"), front, back)

    suite("Signals")(
      test("a command that lost a race reports the conflict, and is decided again"):
        for
          (record, recorded) <- recording
          interleave <- Ref.make[Task[Unit]](ZIO.unit)
          factory <- database
          racing = factory.map(BeforeAppend(_, interleave.getAndSet(ZIO.unit).flatten))
          result <- Store[Task](Inventory.model, racing, signals = record).use: store =>
            // Another move lands after the command read the moves, before it appends
            interleave.set(store.execute(limitedMove)(move, author).unit) *>
              store.execute(limitedMove)(move.copy(book = BookId("2")), author)
          reported <- recorded
        yield assertTrue(
          result.isRight,
          reported.collect { case signal: Signal.Command => signal } == List(Signal.Command.Retried("LimitedMove", 1))
        )
      ,
      test("acquiring reports how far each batch built a new version, then that it took over and what it built"):
        val bumped = Versions.TenfoldMentions.id
        for
          (record, recorded) <- recording
          factory <- database
          _ <- Store[Task](Inventory.model, factory).use:
            _.seed(author)(
              shelfBuilt(ShelfBuilt(front, 4)),
              bookMoved(BookMoved(BookId("1"), front, back)),
              bookMoved(BookMoved(BookId("2"), back, front))
            )
          positions <- factory.backend.use: backend =>
            backend.head.flatMap(backend.read(Query.All, Position.start, _).map(_.position).compile.toList)
          _ <- Store[Task](Versions.bumped, factory, Store.Settings(batch = 2), record).use_
          reported <- recorded
        yield assertTrue(
          reported == List(
            Signal.Startup.BuildProgress(bumped, positions(1), positions(2)),
            Signal.Startup.BuildProgress(bumped, positions(2), positions(2)),
            Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true),
            Signal.Startup.Built(bumped)
          )
        )
    )

/** Async read models over the fixture library: how many events concern each shelf, and how many moves there were. */
object Deliveries:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")

  val Mentions = readModel(Inventory.Mentions, int, version = 1, Async)
  val AllMoves = readModel(Inventory.Moves, int, version = 1, Async)

  /** The capacity each shelf was built with, which no move changes. */
  val Capacity = projection("Capacity", by = Shelf)(0).on(shelfBuilt)((_, event) => event.data.capacity)

  val Capacities = readModel(Capacity, int, version = 1, Async)

  val model = EventModel("Deliveries")(
    events,
    constraints = EmptyTuple,
    commands = Inventory.limitedMove,
    readModels = (Mentions, AllMoves, Capacities)
  )

  /** Mentions as a backend keeps it. */
  val mentions: Backend.ReadModel = Store.readModels(model).find(_.id == Mentions.id).get

/** An async read model that weighs every event concerning a shelf by a weight the test changes, as an erasure changes
  * what a fold reads, so a rebuild tells apart rows folded before the change from rows folded after it. Each test makes
  * its own, so tests running at once never see each other's weight.
  */
final class Weights:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val weight: AtomicInteger = AtomicInteger(1)

  val Weighing = projection("Weighted", by = Shelf)(0)
    .on(shelfBuilt)((total, _) => total + weight.get)
    .on(bookMoved)((total, _) => total + weight.get)

  val Weighted = readModel(Weighing, int, version = 1, Async)

  val model =
    EventModel("Weights")(events, constraints = EmptyTuple, commands = Inventory.limitedMove, readModels = Weighted)

  val backend: Backend.ReadModel = Store.readModels(model).head

/** Read models whose parts read one path into two different columns, which a store refuses. */
object Kinds:
  import Agreement.{*, given}

  object LocatedLabels extends ReadModel(Labelling, labels, version = 1, Inline):
    val at = lookup(state => Equal(state.place, Point.schema)).list
    val nearby = lookup(state => Near(state.place)).list

  /** A point read for equality and for nearness. */
  val pointAndValue = EventModel("Agreement")(
    Events(labelled),
    constraints = EmptyTuple,
    commands = label,
    readModels = LocatedLabels
  )

  object SpannedLabels extends ReadModel(Labelling, labels, version = 1, Inline):
    val during = lookup(state => Overlaps(state.slot)(_.from, _.until)).list
    val backwards = lookup(state => Overlaps(state.slot)(_.until, _.from)).list

  /** A span read once forwards and once backwards. */
  val swapped = EventModel("Agreement")(
    Events(labelled),
    constraints = EmptyTuple,
    commands = label,
    readModels = SpannedLabels
  )

/** An inline read model of the fixture library's members, with lookups over where they last brought a book back. */
object Visitors:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val attic: ShelfId = ShelfId("attic")
  val ada: MemberId = MemberId("ada")
  val bob: MemberId = MemberId("bob")
  val cleo: MemberId = MemberId("cleo")
  val dora: MemberId = MemberId("dora")
  val eve: MemberId = MemberId("eve")

  object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
    val lastAt = lookup(state => Equal(state.last.present.shelf, shelfId)).list
    val byLoans = lookup(state => Equal(state.loans, int)).list
    val onlyAt = lookup(state => (Equal(state.last.present.shelf, shelfId), Equal(state.loans, int))).single
    val loansWithin = lookup(state => Range(state.loans, int)).list
    val mostLoans = lookup(state => Descending(state.loans, int)).paged
    val byShelf = lookup(state => Ascending(state.last.present.shelf, shelfId)).list
    val byShelfDescending = lookup(state => Descending(state.last.present.shelf, shelfId)).list

  /** Every member who ever donated a book to a shelf. */
  final case class Donors(members: Set[MemberId])

  val donors: io.taig.otter.Json.Record[Donors] = field("members", memberIds).toRecord.to[Donors]

  val Donating = projection("Donors", by = Shelf)(Donors(Set.empty))
    .on(donated)((donors, event) => Donors(donors.members ++ event.data.donors))

  object Donations extends ReadModel(Donating, donors, version = 1, Inline):
    val donatedBy = lookup(state => Contains(state.members, memberId)).list

  /** How many books were ever borrowed, from any shelf. */
  val Tallying =
    projection("Tally", global)(Visits(0, None)).on(borrowed)((tally, _) => tally.copy(loans = tally.loans + 1))

  object Tally extends ReadModel(Tallying, visits, version = 1, Inline):
    val lent = lookup(state => Range(state.loans, int)).paged

  /** `members` donate a book to `shelf` together. */
  def give(shelf: ShelfId, members: MemberId*) =
    donated(Donated(BookId("1"), shelf, members.toSet, rare = false))

  /** `member` borrows a book, which leaves where they last brought one back as it was. */
  def lend(member: MemberId) = borrowed(Borrowed(member, BookId("1"), Location(front)))

  /** `member` borrows a book and brings it back to `shelf`. */
  def visit(member: MemberId, shelf: ShelfId) = returned(Returned(BookId("1"), shelf, Some(member)))

  val model =
    EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (Visited, Donations, Tally)
    )

  /** Read models a store refuses: a filtered path named like the key, a lookup with a long name, a lookup of the whole
    * state, a view named like another read model's table, two lookups named alike in snake case, a view with a long
    * name, and two filters that read one path through different schemas. Besides them, read models named after Grimm's
    * own tables, which a store doesn't refuse.
    */
  object Unnameable:
    val Places = projection("Places", by = Shelf)(Location(ShelfId("")))
      .on(shelfBuilt)((_, event) => Location(event.data.shelf))

    object PlacesByShelf extends ReadModel(Places, location, version = 1, Inline):
      val byShelf = lookup(state => Equal(state.shelf, shelfId)).list

    val shared = EventModel("Places")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = PlacesByShelf
    )

    object LongLookup extends ReadModel(Visiting, visits, version = 1, Inline):
      val byLoansbyLoansbyLoansbyLoansbyLoansbyLoans = lookup(state => Equal(state.loans, int)).list

    val long = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = LongLookup
    )

    object WholeLoans extends ReadModel(Loans, int, version = 1, Inline):
      val having = lookup(state => Equal(state, int)).list

    /** A lookup of the whole state, whose column has no name. */
    val root = EventModel("Loans")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = WholeLoans
    )

    /** Loans, under a name whose first version's table is `view_visiting_v1`. */
    val ViewVisiting = projection("ViewVisiting", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Loans, under a name whose view is `view_visiting_v1`. */
    val VisitingV1 = projection("VisitingV1", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Two read models, the view of the second being the table of the first's first version. */
    val colliding = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (readModel(ViewVisiting, int, version = 1, Inline), readModel(VisitingV1, int, version = 1, Inline))
    )

    object SnakedVisits extends ReadModel(Visiting, visits, version = 1, Inline):
      val byShelf = lookup(state => Equal(state.last.present.shelf, shelfId)).list
      val by_shelf = lookup(state => Equal(state.loans, int)).list

    /** The visitors with two lookups whose names differ, but not once they are snake case, so their indexes would share
      * a name.
      */
    val snaked = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = SnakedVisits
    )

    /** Loans, under the name of Grimm's own table of events. */
    val Event = projection("Event", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** Loans, under the name Grimm's table of events once had. */
    val GrimmEvent = projection("GrimmEvent", by = Member)(0).on(borrowed)((loans, _) => loans + 1)

    /** The loans under the name of Grimm's own table of events. */
    val EventLoans = readModel(Event, int, version = 1, Inline)

    /** Read models named after Grimm's own tables. */
    val internal = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = (EventLoans, readModel(GrimmEvent, int, version = 1, Inline))
    )

    /** Loans, under a name that fits in 63 bytes, but not once it is the name of its view. */
    val Tall = projection("VisitingVisitingVisitingVisitingVisitingVisitingVisiting", by = Member)(0).on(borrowed)(
      (loans, _) => loans + 1
    )

    /** A read model whose view has a name over 63 bytes. */
    val tall = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = readModel(Tall, int, version = 1, Inline)
    )

    /** A location written under another key than `location` writes it. */
    val place: io.taig.otter.Json.Record[Location] = field("place", shelfId).toRecord.to[Location]

    object ConflictingVisits extends ReadModel(Visiting, visits, version = 1, Inline):
      val lastAt = lookup(state => Equal(state.last, location)).list
      val lastPlace = lookup(state => Equal(state.last, place)).list

    val conflicting = EventModel("Visitors")(
      events,
      constraints = EmptyTuple,
      commands = giveBack,
      readModels = ConflictingVisits
    )

  object UnorderableVisits extends ReadModel(Visiting, visits, version = 1, Inline):
    val byPlace = lookup(state => Ascending(state.last, location)).list

  /** The visitors ordered by where they last brought a book back, which is a record. */
  val unorderable = EventModel("Visitors")(
    events,
    constraints = EmptyTuple,
    commands = giveBack,
    readModels = UnorderableVisits
  )

  object RelookedVisits extends ReadModel(Visiting, visits, version = 1, Inline):
    val byLoans = lookup(state => Equal(state.loans, int)).list

  /** The model with the visitors' lookups changed, at the same version. */
  val relooked = EventModel("Visitors")(
    events,
    constraints = EmptyTuple,
    commands = giveBack,
    readModels = RelookedVisits
  )

/** Inline read models over the fixture library: one kept by shelf, one global, and one whose fold fails on a shelf
  * built without capacity.
  */
object Inventory:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val author: Author = Author(member = None)
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")
  val attic: ShelfId = ShelfId("attic")

  /** How many events concern each shelf: a move concerns both of its shelves. */
  val Mentions = projection("Mentions", by = Shelf)(0)
    .on(shelfBuilt)((count, _) => count + 1)
    .on(bookMoved)((count, _) => count + 1)

  /** How many moves there were, anywhere. */
  val Moves = projection("Moves", global)(0).on(bookMoved)((count, _) => count + 1)

  /** A hundred places spread over a shelf's capacity, which divides by zero for a shelf without one. */
  val Density = projection("Density", by = Shelf)(0).on(shelfBuilt)((_, event) => 100 / event.data.capacity)

  val ShelfMentions = readModel(Mentions, int, version = 1, Inline)
  val AllMoves = readModel(Moves, int, version = 1, Inline)
  val ShelfDensity = readModel(Density, int, version = 2, Inline)

  val TooManyMoves = rejection("TooManyMoves")

  /** Moves a book, but only two books in all. */
  val limitedMove = command[Move]("LimitedMove")
    .reads(_ => (moves = Moves))
    .emits(bookMoved)
    .rejects(TooManyMoves)
    .decide: (input, state, _, _) =>
      if state.moves >= 2 then Left(TooManyMoves)
      else Right(Accept(List(bookMoved(BookMoved(input.book, input.from, input.to))), ()))

  val model = EventModel("Inventory")(
    events,
    constraints = EmptyTuple,
    commands = limitedMove,
    readModels = (ShelfMentions, AllMoves, ShelfDensity)
  )

  /** The inventory as later deploys declare it: with mentions at another version, changed without a bump, or gone. */
  object Versions:
    /** Ten for every event that concerns a shelf, so a version built from the start differs from version 1 at every
      * shelf.
      */
    val Tenfold = projection("Mentions", by = Shelf)(0)
      .on(shelfBuilt)((count, _) => count + 10)
      .on(bookMoved)((count, _) => count + 10)

    val TenfoldMentions = readModel(Tenfold, int, version = 2, Inline)

    /** Mentions counted from one: a changed initial state, at the same version. */
    val FromOne = projection("Mentions", by = Shelf)(1)
      .on(shelfBuilt)((count, _) => count + 1)
      .on(bookMoved)((count, _) => count + 1)

    val bumped = EventModel("Inventory")(
      events,
      constraints = EmptyTuple,
      commands = limitedMove,
      readModels = (TenfoldMentions, AllMoves, ShelfDensity)
    )

    val unbumped = EventModel("Inventory")(
      events,
      constraints = EmptyTuple,
      commands = limitedMove,
      readModels = (readModel(FromOne, int, version = 1, Inline), AllMoves, ShelfDensity)
    )

    val undeclared =
      EventModel("Inventory")(
        events,
        constraints = EmptyTuple,
        commands = limitedMove,
        readModels = (AllMoves, ShelfDensity)
      )

/** Mentions beside an async read model of the moves whose fold fails while the test says so. Each test makes its own,
  * so tests running at once never see each other's failures.
  */
final class Fragility:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*

  val failing: AtomicBoolean = AtomicBoolean(false)

  // A handler that fails is what this read model is for
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Breaking = projection("Fragile", global)(0).on(bookMoved): (moves, _) =>
    if failing.get then throw new IllegalStateException("Failing on purpose") else moves + 1

  val Fragile = readModel(Breaking, int, version = 1, Async)

  val model = EventModel("Fragility")(
    events,
    constraints = EmptyTuple,
    commands = Inventory.limitedMove,
    readModels = (Deliveries.Mentions, Fragile)
  )
