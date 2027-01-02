package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Tag
import io.taig.grimm.scenario.Agreement
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.Members
import io.taig.grimm.scenario.register
import io.taig.grimm.store.Backend
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.Store
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

import java.io.PrintWriter
import java.io.StringWriter
import java.util.UUID

/** What a failed statement shows: the statement, Postgres's error code and the constraint it broke, and never a value,
  * neither one the statement was given nor one Postgres or the driver found. Tagged `postgres`, so a run without Docker
  * can leave it out.
  */
object StatementFailureTest extends ZIOSpecDefault:
  /** What no failure shows, wherever it was stored. */
  val secret: String = "Lovelace"

  /** Another id than the one [[holding]] gives its event. */
  val zero: UUID = UUID(0, 0)

  /** An event whose data holds `value`. */
  def holding(value: String): NewEvent = event(1, "Introduced", Tag("Member", "ada"))
    .copy(data = Json.obj("name" -> Json.fromString(value)))

  /** Runs `statement` on `config`'s database, as an operator would. */
  def execute(config: PostgresConfig)(statement: String): Task[Unit] =
    PostgresBackend.pool[Task](config, size = 1).use(_.use(_.execute(sql"#$statement".command))).unit

  /** A schema of its own, migrated. */
  val migrated: Task[PostgresConfig] =
    TestPostgres.fresh.tap(config => PostgresBackend.factory[Task](config).backend.use_)

  /** Runs `body` on the backend of `config`. */
  def on[A](config: PostgresConfig)(body: Backend[Task] => Task[A]): Task[A] =
    PostgresBackend.factory[Task](config).backend.use(body)

  /** Runs `body` on a backend that keeps `readModels`, registered, on a schema of its own: a store refuses a value that
    * Postgres can't read before its backend sees it (ADR 0037).
    */
  def keeping[A](readModels: List[Backend.ReadModel])(body: Backend[Task] => Task[A]): Task[A] =
    TestPostgres.fresh.flatMap: config =>
      PostgresBackend
        .factory[Task](config)
        .open(readModels)
        .use(backend => ZIO.foreachDiscard(readModels)(backend.register) *> body(backend))

  /** Everything `task`'s failure shows: its message, its stack trace, every cause's and suppressed one's, and its
    * fields. Fails if `task` succeeds.
    */
  def shown(task: Task[Any]): Task[String] =
    task.flip.mapBoth(
      _ => IllegalStateException("The statement didn't fail"),
      throwable =>
        val writer = StringWriter()
        throwable.printStackTrace(PrintWriter(writer, true))
        val fields = throwable match
          case product: Product => product.productIterator.mkString("\n")
          case _                => ""
        s"$writer\n$fields"
    )

  override val spec: Spec[TestEnvironment, Any] = suite("StatementFailure")(
    test(
      "a statement that Postgres refuses fails with its code, the constraint and the statement, and without a cause"
    ):
      for
        config <- migrated
        _ <- execute(config)(
          s"ALTER TABLE ${config.schema}.event ADD CONSTRAINT event_refused CHECK (type <> 'Introduced')"
        )
        failure <- on(config)(_.appending(_.insert(NonEmptyList.of(holding(secret)), condition = None))).flip
      yield failure match
        case failure @ StatementFailure(problem, code, constraint, statement) =>
          assertTrue(
            problem.startsWith(
              "Postgres failed a statement with CheckViolation (23514) on the constraint event_refused of the table event"
            ),
            code.contains("23514"),
            constraint.contains("event_refused"),
            statement.exists(_.contains("INSERT INTO")),
            Option(failure.getCause).isEmpty
          )
        case other => assertNever(s"Expected a StatementFailure, got $other")
    ,
    test("an event that a constraint refuses shows neither its data nor the row Postgres quotes"):
      for
        config <- migrated
        _ <- execute(config)(
          s"ALTER TABLE ${config.schema}.event ADD CONSTRAINT event_refused CHECK (type <> 'Introduced')"
        )
        failure <- shown(on(config)(_.appending(_.insert(NonEmptyList.of(holding(secret)), condition = None))))
      yield assertTrue(
        !failure.contains(secret),
        failure.contains("23514"),
        failure.contains("event_refused"),
        failure.contains("INSERT INTO")
      )
    ,
    test("an event that is taken already doesn't show the key Postgres quotes"):
      for
        config <- migrated
        _ <- execute(config)(s"CREATE UNIQUE INDEX event_name ON ${config.schema}.event ((data ->> 'name'))")
        failure <- shown(
          on(config)(_.appending(_.insert(NonEmptyList.of(holding(secret), holding(secret).copy(id = zero)), None)))
        )
      yield assertTrue(!failure.contains(secret), failure.contains("23505"), failure.contains("event_name"))
    ,
    test("an event that Postgres can't read as an argument doesn't show it, nor the part Postgres stopped at"):
      for
        config <- migrated
        failure <- shown(on(config)(_.appending(_.insert(NonEmptyList.of(holding(s"$secret\u0000")), None))))
      yield assertTrue(!failure.contains(secret), failure.contains("22P05"), failure.contains("INSERT INTO"))
    ,
    test("an event that is refused only once its transaction commits doesn't show the key Postgres quotes"):
      for
        config <- migrated
        _ <- execute(config)(
          s"ALTER TABLE ${config.schema}.event ADD CONSTRAINT event_data UNIQUE (data) DEFERRABLE INITIALLY DEFERRED"
        )
        failure <- shown(
          on(config)(_.appending(_.insert(NonEmptyList.of(holding(secret), holding(secret).copy(id = zero)), None)))
        )
      yield assertTrue(!failure.contains(secret), failure.contains("23505"), failure.contains("event_data"))
    ,
    test("an event that the driver can't read doesn't show the row it found"):
      // Short enough for the driver to show all of it, as it cuts what it shows
      val short = "Ada"
      for
        config <- migrated
        failure <- on(config): backend =>
          for
            _ <- backend.appending(_.insert(NonEmptyList.of(holding(short)), condition = None))
            _ <- execute(config)(s"UPDATE ${config.schema}.event SET recorded = 'infinity'")
            head <- backend.head
            failure <- shown(backend.read(Query.All, Position.start, head).compile.toList)
          yield failure
      yield assertTrue(!failure.contains(short), failure.contains("SELECT position, id, type"))
    ,
    test("a row of a read model that a constraint refuses shows neither its state nor its personal values"):
      import Members.*
      for
        config <- TestPostgres.fresh
        failure <- Store
          .postgres[Task](Members.model, config)
          .use: store =>
            execute(config)(
              s"ALTER TABLE ${config.schema}.named_v1 ADD CONSTRAINT named_refused CHECK (member <> 'ada')"
            ) *> shown(store.seed(Members.author)(introduce(Members.ada, s"Ada $secret")))
      yield assertTrue(
        !failure.contains(secret),
        failure.contains("23514"),
        failure.contains("named_refused"),
        failure.contains("INSERT INTO")
      )
    ,
    test("a key that a constraint refuses is shown neither as the statement was given it nor as Postgres quotes it"):
      val grace = Tag("Member", "grace")
      for
        config <- migrated
        _ <- execute(config)(
          s"ALTER TABLE ${config.schema}.key ADD CONSTRAINT key_refused CHECK (subject <> '${grace.show}')"
        )
        failure <- shown(PostgresKeyStore[Task](config).use(_.createOrGet(Set(Tag("Member", "ada"), grace))))
      yield assertTrue(
        // 32 bytes, as the statement's base64 and as Postgres's hex
        "[A-Za-z0-9+/]{43}=".r.findFirstIn(failure).isEmpty,
        "[0-9a-f]{64}".r.findFirstIn(failure).isEmpty,
        failure.contains("23514"),
        failure.contains("key_refused"),
        failure.contains("INSERT INTO")
      )
    ,
    test("a lookup's argument that Postgres can't read isn't shown"):
      val argument = Json.fromString(s"$secret\u0000")
      val search = Backend.Search(Agreement.Labelled.id, "byLabel", List(Some(argument)))
      for failure <- keeping(Store.readModels(Agreement.model))(backend =>
          shown(backend.lookup(search, after = None, limit = None))
        )
      yield assertTrue(!failure.contains(secret), failure.contains("22P05"), failure.contains("FROM"))
    ,
    test("a key of a row that Postgres can't read isn't shown"):
      for failure <- keeping(Store.readModels(Inventory.model)): backend =>
          shown(backend.rows(Inventory.ShelfMentions.id, List(List(s"$secret\u0000"))))
      yield assertTrue(!failure.contains(secret), failure.contains("22021"), failure.contains("SELECT"))
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
