package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Inline
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.LibraryScenarios
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import skunk.codec.all.int4
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.MILLISECONDS

/** What only Postgres can get wrong: its store-wide lock, and a schema that several nodes start on. */
object PostgresBackendTest extends ZIOSpecDefault:
  import LibraryScenarios.*

  /** Runs `f` while another transaction holds the store-wide lock of `config`'s schema. */
  def holdingTheLock[A](config: PostgresConfig)(f: Task[A]): Task[A] =
    PostgresBackend
      .pool[Task](config)
      .use(_.use: session =>
        session.transaction
          .use(_ => session.unique(PostgresBackend.lock)((PostgresBackend.Lock.Append, config.schema)) *> f))

  /** `backend`, counting its appends in `appends`. */
  def counting(backend: Backend.Factory[Task], appends: Ref[Int]): Backend.Factory[Task] = readModels =>
    backend(readModels).map: backend =>
      new Backend[Task]:
        override def head = backend.head
        override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
        override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
          appends.update(_ + 1) *> backend.append(events, condition)
        override def get(id: ReadModel.Id, key: List[String]) = backend.get(id, key)

  val timeout: FiniteDuration = FiniteDuration(200, MILLISECONDS)

  /** `Inventory`'s read model of mentions, at the same version, but with its state as text: what a changed declaration
    * without a version bump would read from the rows the old one wrote.
    */
  object Retyped:
    import io.taig.otter.component.JsonComponent.string

    val Mentions = projection("Mentions", by = Shelf)("").on(shelfBuilt)((marks, _) => marks + "|")

    val ShelfMentions = readModel(Mentions, string, version = 1, Inline)

    val model =
      EventModel("Inventory")(events, constraints = EmptyTuple, commands = Inventory.limitedMove, ShelfMentions)

  override def spec: Spec[TestEnvironment, Any] = suite("PostgresBackendTest")(
    test("an append that waits longer than its lock timeout is a defect, and the command isn't retried"):
      for
        config <- TestPostgres.fresh.map(_.copy(lockTimeout = timeout))
        appends <- Ref.make(0)
        exit <- Store[Task](library, counting(PostgresBackend[Task](config, _), appends)).use: store =>
          store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 1))) *>
            holdingTheLock(config)(store.execute(borrow)(Borrow(alice, BookId("1"), front), librarian).exit)
        count <- appends.get
      // One append for the seed, one for the command
      yield assertTrue(exit == Exit.fail(Defect.LockTimeout(timeout)), count == 2)
    ,
    test(
      "a row that doesn't decode fails a fetch, and an append folding into it rolls back, naming version and position"
    ):
      for
        config <- TestPostgres.fresh
        _ <- Store
          .postgres[Task](Inventory.model, config)
          .use(_.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 4))))
        (fetched, appended) <- Store
          .postgres[Task](Retyped.model, config)
          .use: store =>
            store.get(Retyped.ShelfMentions, front).exit <*>
              store.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 5))).exit
        mentions <- Store.postgres[Task](Inventory.model, config).use(_.get(Inventory.ShelfMentions, front))
      yield assertTrue(
        fetched match
          case Exit.Failure(cause) =>
            cause.failureOption.exists:
              case Defect.UndecodableRow(id, key, _) => id == ReadModel.Id("Mentions", 1) && key == List("front")
              case _                                 => false
          case Exit.Success(_) => false
        ,
        appended match
          case Exit.Failure(cause) =>
            cause.failureOption.exists:
              case Defect.Unfoldable(id, position, _) => id == ReadModel.Id("Mentions", 1) && position.value > 0
              case _                                  => false
          case Exit.Success(_) => false
        ,
        mentions == 1
      )
    ,
    test("stores that start together on one new schema all start, and share its events"):
      for
        config <- TestPostgres.fresh
        heads <- ZIO.foreachPar(List.range(0, 8)): n =>
          PostgresBackend[Task](config, Nil).use: backend =>
            backend.append(NonEmptyList.of(event(n.toLong, "A")), condition = None) *> backend.head
        events <- PostgresBackend[Task](config, Nil).use: backend =>
          backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(heads.size == 8, events.map(_.id.getLeastSignificantBits).sorted == List.range(0L, 8L))
    ,
    test("a store started again on its schema keeps its events"):
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend[Task](config, Nil).use(_.append(NonEmptyList.of(event(1, "A")), condition = None))
        events <- PostgresBackend[Task](config, Nil).use: backend =>
          backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(events.map(_.id.getLeastSignificantBits) == List(1L))
    ,
    test("a store refuses a schema that a newer release migrated, and leaves its version as it is"):
      val newer = Migrations.version + 1
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend[Task](config, Nil).use_
        // What a release with one more migration would have recorded
        _ <- PostgresBackend
          .pool[Task](config)
          .use(_.use(_.execute(sql"UPDATE #${config.schema}.grimm_meta SET version = $int4".command)(newer)))
        first <- PostgresBackend[Task](config, Nil).use_.exit
        second <- PostgresBackend[Task](config, Nil).use_.exit
      yield assertTrue(
        first == Exit.fail(Defect.UnknownSchemaVersion(newer, Migrations.version)),
        second == first
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
