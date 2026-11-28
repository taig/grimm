package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import cats.effect.Resource
import io.taig.grimm.Fixture.*
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.scenario.Conformance.event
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
  def counting(backend: Resource[Task, Backend[Task]], appends: Ref[Int]): Resource[Task, Backend[Task]] =
    backend.map: backend =>
      new Backend[Task]:
        override def head = backend.head
        override def read(query: Query, after: Position, upTo: Position) = backend.read(query, after, upTo)
        override def append(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]) =
          appends.update(_ + 1) *> backend.append(events, condition)

  val timeout: FiniteDuration = FiniteDuration(200, MILLISECONDS)

  override def spec: Spec[TestEnvironment, Any] = suite("PostgresBackendTest")(
    test("an append that waits longer than its lock timeout is a defect, and the command isn't retried"):
      for
        config <- TestPostgres.fresh.map(_.copy(lockTimeout = timeout))
        appends <- Ref.make(0)
        exit <- Store[Task](library, counting(PostgresBackend[Task](config), appends)).use: store =>
          store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 1))) *>
            holdingTheLock(config)(store.execute(borrow)(Borrow(alice, BookId("1"), front), librarian).exit)
        count <- appends.get
      // One append for the seed, one for the command
      yield assertTrue(exit == Exit.fail(Defect.LockTimeout(timeout)), count == 2)
    ,
    test("stores that start together on one new schema all start, and share its events"):
      for
        config <- TestPostgres.fresh
        heads <- ZIO.foreachPar(List.range(0, 8)): n =>
          PostgresBackend[Task](config).use: backend =>
            backend.append(NonEmptyList.of(event(n.toLong, "A")), condition = None) *> backend.head
        events <- PostgresBackend[Task](config).use: backend =>
          backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(heads.size == 8, events.map(_.id.getLeastSignificantBits).sorted == List.range(0L, 8L))
    ,
    test("a store started again on its schema keeps its events"):
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend[Task](config).use(_.append(NonEmptyList.of(event(1, "A")), condition = None))
        events <- PostgresBackend[Task](config).use: backend =>
          backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(events.map(_.id.getLeastSignificantBits) == List(1L))
    ,
    test("a store refuses a schema that a newer release migrated, and leaves its version as it is"):
      val newer = Migrations.version + 1
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend[Task](config).use_
        // What a release with one more migration would have recorded
        _ <- PostgresBackend
          .pool[Task](config)
          .use(_.use(_.execute(sql"UPDATE #${config.schema}.grimm_meta SET version = $int4".command)(newer)))
        first <- PostgresBackend[Task](config).use_.exit
        second <- PostgresBackend[Task](config).use_.exit
      yield assertTrue(
        first == Exit.fail(Defect.UnknownSchemaVersion(newer, Migrations.version)),
        second == first
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
