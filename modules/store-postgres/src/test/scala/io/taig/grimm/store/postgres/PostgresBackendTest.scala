package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.EventModel
import io.taig.grimm.Fixture.*
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.scenario.BeforeAppend
import io.taig.grimm.scenario.Conformance
import io.taig.grimm.scenario.Conformance.accepted
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.Deploys
import io.taig.grimm.scenario.Forwarding
import io.taig.grimm.scenario.Handovers
import io.taig.grimm.scenario.Inventory
import io.taig.grimm.scenario.LibraryScenarios
import io.taig.grimm.scenario.Returns
import io.taig.grimm.scenario.Takeovers
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.TenureNumber
import skunk.circe.codec.all.jsonb
import skunk.codec.all.bool
import skunk.codec.all.int4
import skunk.codec.all.int8
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.duration.MILLISECONDS
import scala.concurrent.duration.SECONDS

/** What only Postgres can get wrong: its store-wide lock, and a schema that several nodes start on. */
object PostgresBackendTest extends ZIOSpecDefault:
  import LibraryScenarios.*

  /** Runs `task` while another transaction holds the store-wide lock of `config`'s schema. */
  def holdingTheLock[A](config: PostgresConfig)(task: Task[A]): Task[A] =
    PostgresBackend
      .pool[Task](config, config.poolSize)
      .use(_.use: session =>
        session.transaction
          .use(_ => session.unique(PostgresBackend.lock)((PostgresBackend.Lock.Append, config.schema)) *> task))

  /** `backend`, counting its appends in `appends`. */
  def counting(backend: Backend.Factory[Task], appends: Ref[Int]): Backend.Factory[Task] =
    backend.map(BeforeAppend(_, appends.update(_ + 1)))

  /** How many statements on its tables a store of `model` executes for `append`, once an earlier one wrote the rows it
    * folds into.
    */
  def statements[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](model: X)(
      append: Store[Task, model.type] => Task[Unit]
  ): Task[Int] =
    for
      config <- TestPostgres.counting
      statements <- Store
        .postgres[Task](model, config)
        .use: store =>
          for
            _ <- append(store)
            before <- TestPostgres.executed(config)
            _ <- append(store)
            after <- TestPostgres.executed(config)
          yield after - before
    yield statements

  val timeout: FiniteDuration = FiniteDuration(200, MILLISECONDS)

  /** Runs `statement` on `config`'s database, as the application's own SQL would. */
  def execute(config: PostgresConfig)(statement: String): Task[Unit] =
    PostgresBackend.pool[Task](config, config.poolSize).use(_.use(_.execute(sql"#$statement".command))).unit

  /** Ends the sessions that hold the advisory lock `lock` named `name`, as Postgres does once their node is gone, and
    * waits until they are.
    */
  def terminate(config: PostgresConfig)(lock: Int, name: String): Task[Unit] =
    execute(config)(
      s"""DO $$$$ BEGIN PERFORM pg_terminate_backend(pid, 10000) FROM pg_locks
          WHERE locktype = 'advisory' AND classid = $lock
          AND objid = (hashtext('$name')::bigint & 4294967295)::oid; END $$$$"""
    )

  /** Ends every connection to `config`'s database, as a restart of it does. */
  def restarted(config: PostgresConfig): Task[Unit] =
    execute(config)(
      """DO $$ BEGIN PERFORM pg_terminate_backend(pid, 10000) FROM pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid(); END $$"""
    )

  /** How often an application calls `open` again until it gives up. */
  val patiently: Schedule[Any, Any, Any] = Schedule.recurs(20) && Schedule.spaced(Duration.fromMillis(100))

  /** How the next release of Grimm opens the schema `config` names, whose own tables `migration` changes, a statement
    * after another, each given the quoted schema.
    */
  def ahead(config: PostgresConfig)(migration: (String => String)*): Backend.Factory[Task] =
    PostgresBackend.factory[Task](config, Migrations.all :+ migration.toList)

  /** Every column and index in `config`'s schema, each described on a line of its own, and the version of its tables.
    */
  def structure(config: PostgresConfig): Task[List[String]] =
    PostgresBackend
      .pool[Task](config, config.poolSize)
      .use:
        _.use: session =>
          session
            .execute(
              sql"""SELECT concat_ws(' ', table_name, column_name, data_type, is_nullable, column_default)
                    FROM information_schema.columns WHERE table_schema = ${skunk.codec.all.text}
                    UNION ALL
                    SELECT indexdef FROM pg_indexes WHERE schemaname = ${skunk.codec.all.text}
                    UNION ALL
                    SELECT concat('version ', version) FROM #${PostgresBackend.quote(config.schema)}.meta
                    ORDER BY 1""".query(skunk.codec.all.text)
            )((config.schema, config.schema))

  /** The state of the row at `shelf` that the view of mentions shows, if any. */
  def viewed(config: PostgresConfig, shelf: String): Task[Option[Json]] =
    PostgresBackend
      .pool[Task](config, config.poolSize)
      .use(
        _.use(
          _.option(
            sql"SELECT state FROM #${config.schema}.view_mentions WHERE shelf = ${skunk.codec.all.text}".query(jsonb)
          )(shelf)
        )
      )

  /** Whether `config`'s schema has a table or view named `name`. */
  def exists(config: PostgresConfig, name: String): Task[Boolean] =
    PostgresBackend
      .pool[Task](config, config.poolSize)
      .use(
        _.use(
          _.unique(sql"SELECT to_regclass(${skunk.codec.all.text}) IS NOT NULL".query(bool))(s"${config.schema}.$name")
        )
      )

  /** The indexes of `config`'s schema whose names are `LIKE` `pattern`, by name, each as its method and columns. */
  def definitions(config: PostgresConfig, pattern: String): Task[List[(String, String)]] =
    PostgresBackend
      .pool[Task](config, config.poolSize)
      .use(
        _.use(
          _.execute(
            sql"""SELECT indexname::text, indexdef FROM pg_indexes
                  WHERE schemaname = ${skunk.codec.all.text} AND indexname LIKE ${skunk.codec.all.text}
                  ORDER BY indexname""".query(skunk.codec.all.text *: skunk.codec.all.text)
          )((config.schema, pattern))
        )
      )
      .map(_.map((name, definition) => name -> definition.replaceAll(".* USING ", "")))

  override val spec: Spec[TestEnvironment, Any] = suite("PostgresBackendTest")(
    test("the key store creates, gets and destroys keys while another transaction holds the store-wide lock"):
      val ada = io.taig.grimm.Tag("Member", "ada")
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend.factory[Task](config).backend.use_
        exit <- holdingTheLock(config):
          PostgresKeyStore[Task](config)
            .use(keys => keys.createOrGet(Set(ada)) *> keys.get(Set(ada)) *> keys.destroy(ada))
            .timeout(Duration.fromSeconds(10))
      yield assertTrue(exit == Some(()))
    ,
    suite("a command that waits longer than its lock timeout is a defect, and isn't retried")(
      List("to append" -> Store.Settings.default, "to read, on its last attempt" -> Store.Settings(retries = 0)).map:
        (waits, settings) =>
          test(waits):
            for
              config <- TestPostgres.fresh.map(_.copy(lockTimeout = timeout))
              appends <- Ref.make(0)
              factory = counting(PostgresBackend.factory[Task](config), appends)
              exit <- Store[Task](library, factory, settings).use: store =>
                store.seed(librarian)(shelfBuilt(ShelfBuilt(front, capacity = 1))) *>
                  holdingTheLock(config)(store.execute(borrow)(Borrow(alice, BookId("1"), front), librarian).exit)
              count <- appends.get
            // One append for the seed, one for the command
            yield assertTrue(exit == Exit.fail(Defect.LockTimeout(timeout)), count == 2)
      *
    ),
    test("an append updates its inline read models with two statements, whether there is one of them or eight"):
      val returning = Returns.bring(front, Some(alice))
      for
        none <- statements(Returns.none)(_.seed(Returns.author)(returning))
        one <- statements(Returns.one)(_.seed(Returns.author)(returning))
        eight <- statements(Returns.eight)(_.seed(Returns.author)(returning))
      // The read of the tenure and the insert, and then the read of the rows and the write that moves the checkpoints
      yield assertTrue(none == 2, one == 4, eight == 4)
    ,
    test("a row that a command changed is read as the command left it without another statement"):
      val returning = Returned(BookId("1"), front, member = None)
      val executing =
        (store: Store[Task, Returns.one.type]) => store.execute(giveBack)(returning, Returns.author).accepted
      for
        executed <- statements(Returns.one)(executing(_).unit)
        left <- statements(Returns.one): store =>
          executing(store).flatMap(accepted => store.get(Returns.ShelfReturns, front, after = accepted)).unit
        fetched <- statements(Returns.one)(store => executing(store) *> store.get(Returns.ShelfReturns, front).unit)
      yield assertTrue(left == executed, fetched == executed + 1)
    ,
    test(
      "a row that doesn't decode fails a fetch, and an append folding into it rolls back, naming version and position"
    ):
      for
        config <- TestPostgres.fresh
        _ <- Store
          .postgres[Task](Inventory.model, config)
          .use(_.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 4))))
        _ <- execute(config)(s"""UPDATE ${config.schema}.mentions_v1 SET state = '"text"'::jsonb""")
        (fetched, appended, before, after) <- Store
          .postgres[Task](Inventory.model, config)
          .use: store =>
            for
              fetched <- store.get(Inventory.ShelfMentions, front).exit
              before <- PostgresBackend.factory[Task](config).backend.use(_.head)
              appended <- store.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 5))).exit
              after <- PostgresBackend.factory[Task](config).backend.use(_.head)
            yield (fetched, appended, before, after)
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
        after == before
      )
    ,
    test("the view of a read model shows its current version, and a new version replaces it and drops the old table"):
      for
        config <- TestPostgres.fresh
        _ <- Store
          .postgres[Task](Inventory.model, config)
          .use(_.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 4))))
        first <- viewed(config, "front")
        _ <- Store.postgres[Task](Inventory.Versions.bumped, config).use_
        second <- viewed(config, "front")
        old <- exists(config, "mentions_v1")
      yield assertTrue(first.contains(Json.fromInt(1)), second.contains(Json.fromInt(10)), !old)
    ,
    test("the view of a read model shows the columns its lookups derive, named after their paths, of their scalars"):
      import io.taig.grimm.scenario.Visitors
      for
        config <- TestPostgres.fresh
        _ <- Store
          .postgres[Task](Visitors.model, config)
          .use(_.seed(Visitors.author)(Visitors.visit(Visitors.ada, front), Visitors.lend(Visitors.bob)))
        shelves <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.execute(
                sql"SELECT member, last_shelf, loans FROM #${config.schema}.view_visiting ORDER BY member"
                  .query(skunk.codec.all.text *: skunk.codec.all.text.opt *: skunk.codec.all.numeric.opt)
              )
            )
          )
      yield assertTrue(
        shelves == List(
          ("ada", Some("front"), Some(BigDecimal(0))),
          ("bob", None, Some(BigDecimal(1)))
        )
      )
    ,
    test("each lookup has an index per method: a B-tree over its columns and then the key, in its direction, or a GIN"):
      import io.taig.grimm.scenario.Visitors
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Visitors.model, config).use_
        indexes <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.execute(
                sql"""SELECT indexname::text, indexdef FROM pg_indexes
                      WHERE schemaname = ${skunk.codec.all.text} AND tablename IN ('visiting_v1', 'donors_v1')
                      AND indexname NOT IN ('visiting_v1_pkey', 'donors_v1_pkey')
                      ORDER BY indexname""".query(skunk.codec.all.text *: skunk.codec.all.text)
              )(config.schema)
            )
          )
      yield assertTrue(
        indexes.map((name, definition) => name -> definition.replaceAll(".* USING ", "")) == List(
          "donors_v1_lookup_donated_by_gin" -> "gin (members)",
          "visiting_v1_lookup_by_loans" -> "btree (loans, member COLLATE \"C\")",
          "visiting_v1_lookup_by_shelf" -> "btree (\"left\"(last_shelf, 128), member COLLATE \"C\")",
          "visiting_v1_lookup_by_shelf_descending" -> "btree (\"left\"(last_shelf, 128) DESC NULLS LAST, member COLLATE \"C\" DESC)",
          "visiting_v1_lookup_last_at" -> "btree (\"left\"(last_shelf, 128), member COLLATE \"C\")",
          "visiting_v1_lookup_loans_within" -> "btree (loans, member COLLATE \"C\")",
          "visiting_v1_lookup_most_loans" -> "btree (loans DESC NULLS LAST, member COLLATE \"C\" DESC)",
          "visiting_v1_lookup_only_at" -> "btree (\"left\"(last_shelf, 128), loans, member COLLATE \"C\")"
        )
      )
    ,
    test("a lookup over nearness or overlap has a GiST index, its scalar equality columns joined through btree_gist"):
      import io.taig.grimm.scenario.Agreement
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Agreement.model, config).use_
        indexes <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.execute(
                sql"""SELECT indexname::text, indexdef FROM pg_indexes
                      WHERE schemaname = ${skunk.codec.all.text} AND tablename = 'placing_v1'
                      AND (indexname LIKE '%nearby%' OR indexname LIKE '%during%')
                      ORDER BY indexname""".query(skunk.codec.all.text *: skunk.codec.all.text)
              )(config.schema)
            )
          )
      yield assertTrue(
        indexes.map((name, definition) => name -> definition.replaceAll(".* USING ", "")) == List(
          "placing_v1_lookup_during_by_start" -> "btree (size, start, item COLLATE \"C\")",
          "placing_v1_lookup_during_by_start_gist" -> "gist (size, slot)",
          "placing_v1_lookup_during_gist" -> "gist (slot)",
          "placing_v1_lookup_nearby_gist" -> "gist (place)",
          "placing_v1_lookup_nearby_sized" -> "btree (size, item COLLATE \"C\")",
          "placing_v1_lookup_nearby_sized_gist" -> "gist (size, place)",
          "placing_v1_lookup_nearby_within" -> "btree (size, item COLLATE \"C\")",
          "placing_v1_lookup_nearby_within_gist" -> "gist (place)"
        )
      )
    ,
    test("a filter that is left out is no part of the statement, which then reads nothing of the filter's column"):
      import io.taig.grimm.scenario.Omissions
      import io.taig.grimm.scenario.Omissions.{Planned, Talk, planned}
      for
        config <- TestPostgres.fresh
        answers <- Store
          .postgres[Task](Omissions.model, config)
          .use: store =>
            for
              _ <- store.seed(())(planned(Talk("a", Some("hall"), 1, List(Some("scala")))))
              _ <- execute(config)(s"ALTER TABLE ${config.schema}.planning_v1 RENAME COLUMN topics TO renamed")
              without <- store.lookup(Planned.filtered)((Some("hall"), None, None, None))
              filtered <- store.lookup(Planned.filtered)((Some("hall"), None, Some(Some("scala")), None)).either
            yield (without = without, filtered = filtered)
      yield assertTrue(answers.without.map(_.key) == List("a"), answers.filtered.isLeft)
    ,
    test("a filter by what a row doesn't hold is no part of the statement if its argument has no element"):
      import io.taig.grimm.scenario.Exclusions
      import io.taig.grimm.scenario.Exclusions.{Served, Stop, built}
      for
        config <- TestPostgres.fresh
        answers <- Store
          .postgres[Task](Exclusions.model, config)
          .use: store =>
            for
              _ <- store.seed(())(built(Stop("a", zones = Some(List("inner")))))
              _ <- execute(config)(s"ALTER TABLE ${config.schema}.serving_v1 RENAME COLUMN zones TO renamed")
              without <- store.lookup(Served.outside)(Nil)
              filtered <- store.lookup(Served.outside)(List("outer")).either
            yield (without = without, filtered = filtered)
      yield assertTrue(answers.without.map(_.key) == List("a"), answers.filtered.isLeft)
    ,
    test("membership among texts, numbers or booleans is tested once, and among any other elements twice"):
      import io.taig.grimm.scenario.Memberships
      import io.taig.grimm.scenario.Memberships.Boxes
      for
        config <- TestPostgres.counting
        _ <- Store
          .postgres[Task](Memberships.model, config)
          .use: store =>
            store.lookup(Boxes.byText)("a") *>
              store.lookup(Boxes.byNumber)(BigDecimal(1)) *>
              store.lookup(Boxes.byBoolean)(true) *>
              store.lookup(Boxes.byLabel)("a") *>
              store.lookup(Boxes.byNote)(Some("a")) *>
              store.lookup(Boxes.byThing)(Memberships.Thing("a", note = None)) *>
              store.lookup(Boxes.byMixed)(Memberships.Mixed.Text("a")) *>
              store.lookup(Boxes.byTree)(Memberships.Tree.Leaf("a"))
        statements <- TestPostgres.statements(config)
      yield
        /** Whether each statement that tests membership in `column` compares every element as well. */
        def compares(column: String): List[Boolean] =
          statements.filter(_.contains(s"\"$column\" @>")).map(_.contains("jsonb_array_elements"))
        assertTrue(
          List("texts", "numbers", "booleans", "labels").map(compares) == List.fill(4)(List(false)),
          List("notes", "things", "mixed", "trees").map(compares) == List.fill(4)(List(true))
        )
    ,
    test("the B-tree of a lookup holds its orderings, each in its direction, and the key in the last one's"):
      import io.taig.grimm.scenario.Orderings
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Orderings.model, config).use_
        indexes <- definitions(config, "ranking_v1_lookup_%")
      yield assertTrue(
        indexes.filter((name, _) => name.contains("by_topic") || name.endsWith("down_up_down")) == List(
          "ranking_v1_lookup_by_topic" ->
            "btree (rating DESC NULLS LAST, \"left\"(title, 128), song COLLATE \"C\")",
          "ranking_v1_lookup_by_topic_gin" -> "gin (topics)",
          "ranking_v1_lookup_down_up_down" ->
            "btree (rating DESC NULLS LAST, \"left\"(title, 128), released DESC NULLS LAST, song COLLATE \"C\" DESC)"
        )
      )
    ,
    test("the B-tree of a lookup of what is due holds its filters, its orderings, then the instant and the key"):
      import io.taig.grimm.scenario.Dues
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Dues.model, config).use_
        indexes <- definitions(config, "noting_v1_lookup_%")
      yield assertTrue(
        indexes == List(
          "noting_v1_lookup_asked_first" -> "btree (asked DESC NULLS LAST, priority, due, errand COLLATE \"C\")",
          "noting_v1_lookup_by_priority" -> "btree (priority DESC NULLS LAST, due, errand COLLATE \"C\")",
          "noting_v1_lookup_by_time" -> "btree (due, errand COLLATE \"C\")",
          "noting_v1_lookup_filtered" -> "btree (asked, priority DESC NULLS LAST, due, errand COLLATE \"C\")",
          "noting_v1_lookup_filtered_gin" -> "gin (asked, topics)"
        )
      )
    ,
    test("a page of what is due is read from the lookup's index in its order, past a cursor as well, without sorting"):
      import io.taig.grimm.Page
      import io.taig.grimm.scenario.Dues
      import io.taig.grimm.scenario.Dues.{Errand, Open, noon, noted}
      val errands = List.tabulate(5_000): index =>
        Errand(s"errand$index", noon.plusSeconds(index % 200 - 100L), Some(index % 4).filter(_ > 0), index % 3 == 0)
      for
        config <- TestPostgres.explaining
        _ <- ZIO.foreachDiscard(TestPostgres.extensions)(name => execute(config)(s"CREATE EXTENSION $name"))
        found <- Store
          .postgres[Task](Dues.model, config)
          .use: store =>
            for
              _ <- store.seed(())(errands.map(noted(_))*)
              _ <- execute(config)(s"ANALYZE ${config.schema}.noting_v1")
              first <- store.lookup(Open.byPriority)(noon, Page(size = 20))
              next <- store.lookup(Open.byPriority)(noon, Page(size = 20, first.next))
              byTime <- store.lookup(Open.byTime)(noon, Page(size = 20))
              askedFirst <- store.lookup(Open.askedFirst)(noon, Page(size = 20))
              filtered <- store.lookup(Open.filtered)((Some(true), None, noon), Page(size = 20))
            yield List(first, next, byTime, askedFirst, filtered).map(_.rows.size)
        // The lookup's statement alone takes where to seek past. The log may come after the answer
        plans <- TestPostgres.plans(config, "AS seek) request").repeatUntil(_.sizeIs >= found.size)
      yield assertTrue(
        found == List.fill(5)(20),
        plans.map("Index Scan using (\\w+)".r.findFirstMatchIn(_).map(_.group(1))) ==
          List("by_priority", "by_priority", "by_time", "asked_first", "filtered")
            .map(name => Some(s"noting_v1_lookup_$name")),
        plans.filter(_.contains("Sort")) == Nil
      )
    @@ TestAspect.timeout(1.minute),
    test("what a job may take is read from the lookup's index in its order, past the rows that wait, without sorting"):
      import io.taig.grimm.scenario.Dues
      import io.taig.grimm.scenario.Dues.{Errand, Open, noon, noted}
      // The most urgent thousand failed and wait
      val errands = List.tabulate(5_000): index =>
        Errand(f"errand$index%04d", noon.minusSeconds(60), Some(if index < 1_000 then 3 else 1))
      val runner = RunnerId.Job("RunErrands")
      for
        config <- TestPostgres.explaining
        _ <- ZIO.foreachDiscard(TestPostgres.extensions)(name => execute(config)(s"CREATE EXTENSION $name"))
        _ <- Store.postgres[Task](Dues.model, config).use(_.seed(())(errands.map(noted(_))*))
        readModels = Store.readModels(Dues.model)
        found <- PostgresBackend
          .factory[Task](config)
          .open(readModels)
          .use: backend =>
            def startable(limit: Int) =
              val search = Backend.Search(Open.id, "byPriority", List(Some(Json.fromString(noon.toString))))
              backend.startable(search, runner, noon, limit)
            for
              waiting <- startable(1_000)
              _ <- backend.transaction: transaction =>
                waiting.traverse_ : found =>
                  val taken = Backend.Entry.Taken.Row(found.row.key, found.row.position)
                  val since = Backend.Moment(noon, paused = java.time.Duration.ZERO)
                  val failure = Backend.Entry.Failure(since, times = 1, exception = "Closed")
                  transaction.writeEntry(runner, Backend.Entry(taken, noon.plusSeconds(1), Some(failure), start = None))
              _ <- execute(config)(s"ANALYZE ${config.schema}.noting_v1")
              _ <- execute(config)(s"ANALYZE ${config.schema}.entry")
              found <- startable(1)
            yield found.map(_.row.key)
        plans <- TestPostgres.plans(config, "IS NOT TRUE").repeatUntil(_.sizeIs >= 2)
      yield assertTrue(
        found == List(List("errand1000")),
        "Index Scan using (\\w+)".r.findAllMatchIn(plans.last).map(_.group(1)).toList ==
          List("noting_v1_lookup_by_priority", "entry_pkey"),
        plans.last.contains("hashed SubPlan"),
        !plans.last.contains("Sort")
      )
    @@ TestAspect.timeout(1.minute),
    test("the B-tree of a lookup holds the first of its orderings, as many as fit an entry"):
      import io.taig.grimm.scenario.Lengths
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Lengths.leaves, config).use_
        indexes <- definitions(config, "turning_v1_lookup_sorted")
      yield assertTrue(
        indexes == List(
          "turning_v1_lookup_sorted" -> List(
            "\"left\"(title, 128)",
            "\"left\"(genre, 128) DESC NULLS LAST",
            "\"left\"(author, 128)",
            "\"left\"(editor, 128) DESC NULLS LAST",
            "\"left\"(printer, 128)"
          ).mkString("btree (", ", ", ")")
        )
      )
    ,
    test("the B-tree of a lookup holds a column once, though filters and orderings share it, and no more than 32"):
      import Switches.*
      for
        config <- TestPostgres.fresh
        found <- Store
          .postgres[Task](model, config)
          .use: store =>
            store.seed("ada")(switched(at("a", last = false)), switched(at("b", last = true))) *>
              store.lookup(Switched.sorted)(()) <*> store.lookup(Switched.repeated)(false)
        indexes <- definitions(config, "switching_v1_lookup_%")
      yield assertTrue(
        indexes == List(
          "switching_v1_lookup_repeated" -> "btree (first_one, first_two DESC NULLS LAST, board COLLATE \"C\")",
          "switching_v1_lookup_sorted" -> List("first", "second", "third", "fourth")
            .flatMap(row => List("one", "two", "three", "four", "five", "six", "seven", "eight").map(row + "_" + _))
            .mkString("btree (", ", ", ")")
        ),
        found._1.map(_.key) == List("b", "a"),
        found._2.map(_.key) == List("a", "b")
      )
    ,
    test("a lookup by the beginnings of texts has a GIN index, its scalar equality columns joined through btree_gin"):
      import io.taig.grimm.scenario.Beginnings
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Beginnings.model, config).use_
        columns <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.execute(
                sql"""SELECT column_name::text FROM information_schema.columns
                      WHERE table_schema = ${skunk.codec.all.text} AND data_type = 'tsvector'
                      ORDER BY column_name""".query(skunk.codec.all.text)
              )(config.schema)
            )
          )
        indexes <- definitions(config, "searching_v1_lookup_%")
      yield assertTrue(
        // In the table and in the view over it
        columns == List("notes", "notes", "words", "words"),
        indexes == List(
          "searching_v1_lookup_by_search" -> "btree (\"left\"(title, 128), item COLLATE \"C\")",
          "searching_v1_lookup_by_search_gin" -> "gin (words)",
          "searching_v1_lookup_by_words_gin" -> "gin (words)",
          "searching_v1_lookup_filtered" -> "btree (size, \"left\"(title, 128) DESC NULLS LAST, item COLLATE \"C\" DESC)",
          "searching_v1_lookup_filtered_gin" -> "gin (size, words, notes, tags)",
          "searching_v1_lookup_noted_gin" -> "gin (notes)",
          "searching_v1_lookup_noted_if_asked_gin" -> "gin (notes)"
        )
      )
    ,
    test("a lookup by what a row doesn't hold has no index for it, only those of its other parts"):
      import io.taig.grimm.scenario.Exclusions
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Exclusions.model, config).use_
        indexes <- definitions(config, "serving_v1_lookup_%")
      yield assertTrue(
        indexes == List(
          "serving_v1_lookup_by_name" -> "btree (\"left\"(name, 128), stop COLLATE \"C\")",
          "serving_v1_lookup_filtered" -> "btree (platforms, \"left\"(name, 128) DESC NULLS LAST, stop COLLATE \"C\" DESC)",
          "serving_v1_lookup_near_gist" -> "gist (place)",
          "serving_v1_lookup_near_others_gist" -> "gist (place)",
          "serving_v1_lookup_served_only_by_gin" -> "gin (lines)"
        )
      )
    ,
    test(
      "a lookup that counts its rows has the indexes of its filters, without keys to order by, and none to count by"
    ):
      import io.taig.grimm.scenario.Elements
      for
        config <- TestPostgres.fresh
        _ <- Store.postgres[Task](Elements.model, config).use_
        scheduling <- definitions(config, "scheduling_v1_lookup_%")
        narrowing <- definitions(config, "narrowing_v1_lookup_%")
      yield assertTrue(
        scheduling == List(
          "scheduling_v1_lookup_about_gin" -> "gin (topics)",
          "scheduling_v1_lookup_per_topic" -> "btree (published)"
        ),
        narrowing == List(
          "narrowing_v1_lookup_counts" -> "btree (published, size)",
          "narrowing_v1_lookup_counts_gin" -> "gin (published, labels, words)",
          "narrowing_v1_lookup_counts_gist" -> "gist (published, slot)",
          "narrowing_v1_lookup_counts_near_gist" -> "gist (place)",
          "narrowing_v1_lookup_rows" -> "btree (published, size, session COLLATE \"C\")",
          "narrowing_v1_lookup_rows_gin" -> "gin (published, labels, words)",
          "narrowing_v1_lookup_rows_gist" -> "gist (published, slot)",
          "narrowing_v1_lookup_rows_near_gist" -> "gist (place)"
        )
      )
    ,
    test("a store refuses a database that lacks an extension its lookups need, naming the statements that create it"):
      import io.taig.grimm.scenario.Agreement
      for
        config <- TestPostgres.bare
        refused <- Store.postgres[Task](Agreement.model, config).use_.exit
        schema <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(_.unique(sql"SELECT to_regnamespace(${skunk.codec.all.text}) IS NOT NULL".query(bool))(config.schema))
          )
        plain <- Store.postgres[Task](Inventory.model, config).use_.exit
      yield assertTrue(
        refused == Exit.fail(
          Defect.MissingExtensions(
            NonEmptyList.of(
              "CREATE EXTENSION IF NOT EXISTS btree_gin;",
              "CREATE EXTENSION IF NOT EXISTS btree_gist;",
              "CREATE EXTENSION IF NOT EXISTS cube;"
            )
          )
        ),
        !schema,
        plain == Exit.unit
      )
    ,
    test(
      "a view the application's own objects depend on is never replaced: acquire refuses, naming them, and leaves it"
    ):
      for
        config <- TestPostgres.fresh
        _ <- Store
          .postgres[Task](Inventory.model, config)
          .use(_.seed(Inventory.author)(shelfBuilt(ShelfBuilt(front, 4))))
        _ <- execute(config)(
          s"CREATE VIEW ${config.schema}.shelf_report AS SELECT shelf FROM ${config.schema}.view_mentions"
        )
        refused <- Store.postgres[Task](Inventory.Versions.bumped, config).use_.exit
        report <- exists(config, "shelf_report")
        shown <- viewed(config, "front")
        versions <- PostgresBackend.factory[Task](config).backend.use(_.versions)
        mentions <- Store.postgres[Task](Inventory.model, config).use(_.get(Inventory.ShelfMentions, front))
      yield assertTrue(
        refused == Exit.fail(
          Defect.InUse(s"\"${config.schema}\".\"view_mentions\"", NonEmptyList.one(s"${config.schema}.shelf_report"))
        ),
        report,
        shown.contains(Json.fromInt(1)),
        versions.filter(_.id.name == "Mentions").map(version => version.id.version -> version.current).sorted ==
          List(1 -> true),
        mentions == 1
      )
    ,
    test("a function returning the view's rows, or a view on the table of the version replaced, is named too"):
      for
        returning <- TestPostgres.fresh
        _ <- Store.postgres[Task](Inventory.model, returning).use_
        _ <- execute(returning)(
          s"CREATE FUNCTION ${returning.schema}.report() RETURNS SETOF ${returning.schema}.view_mentions " +
            s"LANGUAGE sql BEGIN ATOMIC SELECT * FROM ${returning.schema}.view_mentions; END"
        )
        byFunction <- Store.postgres[Task](Inventory.Versions.bumped, returning).use_.exit
        reading <- TestPostgres.fresh
        _ <- Store.postgres[Task](Inventory.model, reading).use_
        _ <- execute(reading)(s"CREATE VIEW ${reading.schema}.raw AS SELECT state FROM ${reading.schema}.mentions_v1")
        byTable <- Store.postgres[Task](Inventory.Versions.bumped, reading).use_.exit
        shown <- viewed(reading, "front")
        versions <- PostgresBackend.factory[Task](reading).backend.use(_.versions)
      yield assertTrue(
        byFunction == Exit.fail(
          Defect.InUse(
            s"\"${returning.schema}\".\"view_mentions\"",
            NonEmptyList.one(s"function ${returning.schema}.report()")
          )
        ),
        byTable == Exit.fail(
          Defect.InUse(s"\"${reading.schema}\".\"mentions_v1\"", NonEmptyList.one(s"${reading.schema}.raw"))
        ),
        shown.isEmpty,
        versions.filter(_.id.name == "Mentions").map(version => version.id.version -> version.current).sorted ==
          List(1 -> true)
      )
    ,
    test("what depends on the view is found before anything is built, and again if it was created since"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
        report = execute(config)(
          s"CREATE VIEW ${config.schema}.report AS SELECT state FROM ${config.schema}.view_notes"
        )
        start = (written: Task[Any]) =>
          for
            wrote <- Ref.make(false)
            building <- Deploys.interleaved(factory)(written = wrote.set(true) *> written)
            refused <- Store[Task](Deploys.Next.model, building).use_.exit
            wrote <- wrote.get
          yield (refused, wrote)
        (created, late) <- start(report)
        (refused, early) <- start(ZIO.unit)
        inUse = Exit.fail(
          Defect.InUse(s"\"${config.schema}\".\"view_notes\"", NonEmptyList.one(s"${config.schema}.report"))
        )
      yield assertTrue(created == inUse, late, refused == inUse, !early)
    ,
    test(
      "a pool that closes while a statement is on its way waits until that is answered, and closes every connection"
    ):
      for
        config <- TestPostgres.bare
        pool <- Handovers.opened(PostgresBackend.pool[Task](config, size = 2))
        // Another one that is at rest by then
        _ <- pool.store.use(_ => pool.store.use(_ => ZIO.unit))
        sleeping <- pool.store.use(_.unique(sql"SELECT pg_sleep(1) IS NULL".query(bool))).fork
        _ <- Handovers.meanwhile *> sleeping.interruptFork
        closed <- pool.close.exit
        slept <- sleeping.poll.map(_.isDefined)
        // Whatever is left behind may still ask for one, which nobody would close anymore
        late <- pool.store.use(_ => ZIO.unit).exit.replicateZIO(4)
        left <- TestPostgres.container.flatMap(TestPostgres.connections(_, config.database))
      yield assertTrue(closed.isSuccess, slept, late.forall(_.isFailure), left == 0)
    ,
    test("a store whose pool has one connection builds and takes over beside another one"):
      for
        config <- TestPostgres.fresh.map(_.copy(poolSize = 1))
        factory = PostgresBackend.factory[Task](config)
        count <- Store[Task](Takeovers.model, factory).use: store =>
          store.seed("ada")(Takeovers.borrowed) *>
            Store[Task](Deploys.Next.model, factory, Takeovers.impatient).use(_.get(Deploys.Next.Popularity, "emma"))
      yield assertTrue(count == 1)
    ,
    test("a store whose pool has one connection waits beside another one, and follows what that one appends"):
      for
        config <- TestPostgres.fresh.map(_.copy(poolSize = 1))
        factory = PostgresBackend.factory[Task](config)
        (record, recorded) <- Conformance.recording
        running <- Handovers.opened(Store[Task](Takeovers.model, factory))
        lending = running.store.seed("ada")(Takeovers.borrowed)
        count <- Store
          .prepare[Task](Deploys.Next.model, factory, signals = record)
          .use: prepared =>
            for
              _ <- lending
              opening <- prepared.open.fork
              _ <- Handovers
                .eventually(
                  recorded.map(_.contains(Signal.Startup.Waiting(TenureNumber(1), Store.Settings.default.handover)))
                )
              _ <- lending *> running.close
              next <- opening.join
              count <- next.get(Deploys.Next.Popularity, "emma")
            yield count
      yield assertTrue(count == 2)
    ,
    test("a store opens as soon as the process of the running version is gone, although it never closed its store"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        (record, recorded) <- Conformance.recording
        waiting <- Store[Task](Takeovers.model, factory).surround:
          Store
            .prepare[Task](Deploys.Next.model, factory, signals = record)
            .use: prepared =>
              for
                opening <- prepared.open.fork
                waiting <- Handovers.pending(opening)
                _ <- terminate(config)(
                  PostgresBackend.Lock.Occupancy,
                  PostgresBackend.inTenure(config.schema, TenureNumber(1))
                )
                _ <- opening.join
              yield waiting
        reported <- recorded
      yield assertTrue(
        waiting,
        reported.contains(Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true))
      )
    ,
    test("if the process of the node that built is gone, another one builds everything anew and takes over"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
        (record, recorded) <- Conformance.recording
        (waiting, count) <- Store
          .prepare[Task](Deploys.Next.model, factory)
          .use: first =>
            Store
              .prepare[Task](Deploys.Next.model, factory, signals = record)
              .use: second =>
                for
                  opening <- second.open.fork
                  waiting <- Handovers.pending(opening)
                  _ <- terminate(config)(PostgresBackend.Lock.Build, config.schema)
                  next <- opening.join
                  // It only lost its connection, and finds that its version holds the store
                  joined <- first.open
                  _ <- joined.seed("ada")(Takeovers.borrowed)
                  count <- next.get(Deploys.Next.Popularity, "emma")
                yield (waiting, count)
        reported <- recorded
      yield assertTrue(
        waiting,
        count == 2,
        reported.collect { case Signal.Startup.BuildProgress(readModel, _, _) => readModel }.toSet ==
          Set(Deploys.Next.Popularity.id, Deploys.Next.Guestbook.id),
        reported.contains(Signal.Startup.TakenOver(tenure = TenureNumber(2), vacated = true))
      )
    ,
    test("a takeover creates the indexes that are missing, as another node may have built anew what this one built"):
      import io.taig.grimm.scenario.Visitors
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        // Builds up to its indexes, which come last
        unindexed = factory.map: backend =>
          new Forwarding(backend):
            override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
              backend.transaction: transaction =>
                body:
                  new Forwarding.Transaction(transaction):
                    override def index(readModel: Backend.ReadModel) = ZIO.unit
        indexes = definitions(config, "visiting_v1_lookup%").map(_.size)
        before <- Ref.make(0)
        // Right before the takeover, when it is too late to ask who has the right to build
        losing <- Deploys.interleaved(factory)(built =
          terminate(config)(PostgresBackend.Lock.Build, config.schema) *>
            Store.prepare[Task](Visitors.model, Deploys.keeping(unindexed)).use_ *>
            indexes.flatMap(before.set)
        )
        _ <- Store[Task](Visitors.model, losing).use_
        before <- before.get
        after <- indexes
      yield assertTrue(before == 0, after == 7)
    ,
    test("a node that loses the connection it builds on gives up the right to build, and still takes the store over"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
        free <- Ref.make(false)
        lose = terminate(config)(PostgresBackend.Lock.Build, config.schema)
        taking = Deploys
          .node(factory, "another")
          .use(_.awaitBuild(_ == Backend.Builder.Self))
          .timeout(Duration.fromSeconds(10))
          .map(_.isDefined)
        building <- Deploys.interleaved(factory)(written = lose *> taking.flatMap(free.set))
        count <- Store[Task](Deploys.Next.model, building).use(_.get(Deploys.Next.Popularity, "emma"))
        free <- free.get
      yield assertTrue(free, count == 1)
    ,
    test("a node that only waits for its turn can still be opened after the database was restarted"):
      for
        config <- TestPostgres.bare
        factory = PostgresBackend.factory[Task](config)
        _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
        first <- Handovers.opened(Store.prepare[Task](Deploys.Next.model, factory))
        count <- Store
          .prepare[Task](Deploys.Next.model, factory)
          .use: second =>
            first.close *> restarted(config) *>
              // Every connection of the store's pool that is gone fails one attempt
              second.open.retry(patiently).flatMap(_.get(Deploys.Next.Popularity, "emma"))
      yield assertTrue(count == 1)
    ,
    test("a node waits for its turn although it loses its connection meanwhile, and gets it"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        node = Deploys.node(factory, "next")
        (waiting, taken) <- node.use: first =>
          node.use: second =>
            for
              _ <- first.takeBuild *> second.occupy(TenureNumber(7))
              asking <- second.awaitBuild(_ == Backend.Builder.Self).fork
              _ <- terminate(config)(
                PostgresBackend.Lock.Occupancy,
                PostgresBackend.inTenure(config.schema, TenureNumber(7))
              )
              waiting <- Handovers.pending(asking)
              _ <- first.endBuild *> asking.join
              taken <- first.takeBuild
            yield (waiting, taken)
      yield assertTrue(waiting, taken == Backend.Builder.Sibling)
    ,
    test("what a node asks while its connection is cut is asked again over the next one, but not what fails otherwise"):
      val named = (PostgresBackend.Lock.Runners, "cut")
      for
        config <- TestPostgres.fresh
        id <- ZIO.succeed(java.util.UUID.randomUUID)
        cuts <- Ref.make(0)
        failures <- Ref.make(0)
        (taken, failed) <- NodeConnection[Task](config, id)(_ => ZIO.unit).use: connection =>
          for
            taken <- connection.ask: link =>
              link.take(named) <* cuts
                .getAndUpdate(_ + 1)
                .flatMap(cut => terminate(config).tupled(named).when(cut < 2)) <*
                link.session.unique(sql"SELECT true".query(bool))
            failed <- connection
              .ask(link => failures.update(_ + 1) *> link.session.unique(sql"SELECT 1 / 0 = 1".query(bool)))
              .exit
          yield (taken, failed)
        asked <- cuts.get
        once <- failures.get
      yield assertTrue(taken, asked == 3, failed.isFailure, once == 1)
    ,
    test("nodes of one version that ask at once who builds never take each other for the one that does"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        builders <- Deploys
          .node(factory, "next")
          .use: building =>
            val asking = Deploys.node(factory, "after").use(_.takeBuild.replicateZIO(200))
            building.takeBuild *> ZIO.foreachPar(List.range(0, 8))(_ => asking)
      yield assertTrue(builders.flatten.toSet == Set(Backend.Builder.Other))
    ,
    test("a node that built opens after the database was restarted, and builds nothing again"):
      for
        config <- TestPostgres.bare
        factory = PostgresBackend.factory[Task](config)
        (record, recorded) <- Conformance.recording
        _ <- Store[Task](Takeovers.model, factory).use(_.seed("ada")(Takeovers.borrowed))
        (occupied, count) <- Store
          .prepare[Task](Deploys.Next.model, factory, signals = record)
          .use: prepared =>
            for
              _ <- restarted(config)
              next <- prepared.open.retry(patiently)
              count <- next.get(Deploys.Next.Popularity, "emma")
              occupied <- factory.backend.use(_.occupied(TenureNumber(2)))
            yield (occupied, count)
        reported <- recorded
      yield assertTrue(
        // By its new connection, so that the next takeover waits for it
        occupied,
        count == 1,
        reported.collect { case Signal.Startup.BuildProgress(readModel, _, _) => readModel }.sortBy(_.name) ==
          List(Deploys.Next.Popularity.id, Deploys.Next.Guestbook.id)
      )
    ,
    test("a takeover gives up on a view that is still read before any append does, and the running version goes on"):
      for
        config <- TestPostgres.fresh.map(_.copy(lockTimeout = FiniteDuration(2, SECONDS)))
        factory = PostgresBackend.factory[Task](config)
        (refused, appended) <- Store[Task](Takeovers.model, factory).use: store =>
          val lending = store.seed("ada")(Takeovers.borrowed)
          PostgresBackend
            .pool[Task](config, size = 1)
            .use(_.use: session =>
              session.transaction.use: _ =>
                for
                  _ <- lending
                  _ <- session.execute(sql"SELECT state FROM #${config.schema}.view_lendings".query(jsonb))
                  waiting <- Promise.make[Nothing, Unit]
                  building <- Deploys.interleaved(factory)(built = waiting.succeed(()))
                  starting <- Store[Task](Deploys.Next.model, building, Takeovers.impatient).use_.fork
                  // Long enough after the takeover began that this append waits for it
                  appended <- waiting.await *> ZIO.sleep(Duration.fromMillis(300)) *> lending.exit
                  refused <- starting.join.exit
                yield (refused, appended))
        count <- Store[Task](Deploys.Next.model, factory).use(_.get(Deploys.Next.Popularity, "emma"))
      yield assertTrue(
        refused == Exit.fail(Defect.LockTimeout(FiniteDuration(1, SECONDS))),
        appended.isSuccess,
        count == 2
      )
    ,
    suite(
      "a takeover gives up on a process of the running version that froze in a transaction, and can be tried again"
    )(
      List[(String, Backend[Task] => Task[Unit] => Task[Unit])](
        "as one of its runners, while every append goes on" -> (backend =>
          freeze => backend.transaction(_.tenure *> freeze)
        ),
        "as one of its appends" -> (backend => freeze => backend.appending(_ => freeze))
      ).map: (name, freezing) =>
        test(name):
          for
            config <- TestPostgres.fresh.map(_.copy(lockTimeout = FiniteDuration(2, SECONDS)))
            factory = PostgresBackend.factory[Task](config)
            (appended, refused, count) <- Store[Task](Takeovers.model, factory).use: store =>
              val lending = store.seed("ada")(Takeovers.borrowed)
              for
                _ <- lending
                waiting <- Promise.make[Nothing, Unit]
                taking <- Deploys.interleaved(factory)(built = waiting.succeed(()))
                frozen <- Promise.make[Nothing, Unit]
                freezing <- factory.backend
                  .use(freezing(_)(frozen.succeed(()) *> ZIO.sleep(Duration.fromSeconds(8))))
                  .fork
                _ <- frozen.await
                results <- Store
                  .prepare[Task](Deploys.Next.model, taking, Takeovers.impatient)
                  .use: prepared =>
                    for
                      opening <- prepared.open.fork
                      // Long enough after the takeover began that this append waits for whatever that one holds
                      _ <- waiting.await *> ZIO.sleep(Duration.fromMillis(300))
                      appended <- lending.timeout(Duration.fromSeconds(1)).either
                      refused <- opening.join.either
                      _ <- freezing.interrupt
                      count <- prepared.open.flatMap(_.get(Deploys.Next.Popularity, "emma"))
                    yield (appended, refused, count)
              yield results
          yield assertTrue(
            refused == Left(Defect.LockTimeout(FiniteDuration(2, SECONDS))),
            name.startsWith("as one of its appends") || (appended == Right(Some(())) && count == 2)
          )
    ),
    test("a store that is opened during an import waits for it longer than for any other lock"):
      for
        config <- TestPostgres.fresh.map(_.copy(lockTimeout = timeout))
        factory = PostgresBackend.factory[Task](config)
        importing <- Promise.make[Nothing, Unit]
        history = fs2.Stream
          .eval(importing.succeed(()) *> ZIO.sleep(Duration.fromSeconds(1)))
          .as(List(Imported(Takeovers.borrowed, recorded = java.time.Instant.EPOCH, metadata = "ada")))
        imported <- Import[Task](Takeovers.model, factory, since = java.time.Instant.EPOCH)(history).fork
        _ <- importing.await
        count <- Store[Task](Takeovers.model, factory).use(_.get(Takeovers.Popularity, "emma"))
        _ <- imported.join
      yield assertTrue(count == 1)
    ,
    test("a node of the running version opens while the next one creates an index"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        opened <- Ref.make(List.empty[Boolean])
        opening = Store[Task](Takeovers.model, factory).use_
          .timeout(Duration.fromSeconds(10))
          .flatMap(opening => opened.update(opening.isDefined :: _))
        indexing = factory.map: backend =>
          new Forwarding(backend):
            override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
              backend.transaction: transaction =>
                body:
                  new Forwarding.Transaction(transaction):
                    override def index(readModel: Backend.ReadModel) = transaction.index(readModel) *> opening
        _ <- Store[Task](Takeovers.model, factory).use_
        _ <- Store[Task](Deploys.Next.model, indexing).use_
        opened <- opened.get
      yield assertTrue(opened.nonEmpty, opened.forall(identity))
    ,
    test(
      "a write that waits for a takeover is refused, whatever isolation the database's transactions have by default"
    ):
      for
        config <- TestPostgres.bare
        _ <- execute(config)(
          s"ALTER DATABASE ${config.database} SET default_transaction_isolation TO 'repeatable read'"
        )
        factory = PostgresBackend.factory[Task](config)
        refused <- Takeovers.refusedAfterWaiting(factory)(_.settle.unit)
      yield refused
    ,
    test("stores that start together on one new schema all start, and share its events"):
      for
        config <- TestPostgres.fresh
        heads <- ZIO.foreachPar(List.range(0, 8)): index =>
          PostgresBackend
            .factory[Task](config)
            .backend
            .use: backend =>
              backend.appending(_.insert(NonEmptyList.of(event(index.toLong, "A")), condition = None)) *> backend.head
        events <- PostgresBackend
          .factory[Task](config)
          .backend
          .use: backend =>
            backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(heads.size == 8, events.map(_.id.getLeastSignificantBits).sorted == List.range(0L, 8L))
    ,
    test("a store started again on its schema keeps its events"):
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend
          .factory[Task](config)
          .backend
          .use(_.appending(_.insert(NonEmptyList.of(event(1, "A")), condition = None)))
        events <- PostgresBackend
          .factory[Task](config)
          .backend
          .use: backend =>
            backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList)
      yield assertTrue(events.map(_.id.getLeastSignificantBits) == List(1L))
    ,
    test("no name of Grimm's own in its schema starts like a view or holds a version, as a read model's names do"):
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend.factory[Task](config).backend.use_
        names <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.execute(
                sql"""SELECT relname::text FROM pg_class
                      WHERE relnamespace = ${skunk.codec.all.text}::regnamespace ORDER BY relname"""
                  .query(skunk.codec.all.text)
              )(PostgresBackend.quote(config.schema))
            )
          )
      yield assertTrue(
        names.contains("event"),
        names.contains("event_id_key"),
        names.filter(name => name.startsWith("view_") || "_v[0-9]".r.findFirstIn(name).isDefined).isEmpty
      )
    ,
    test("a store refuses a schema whose name is empty or longer than 63 bytes, naming it, and creates nothing"):
      for
        config <- TestPostgres.fresh
        // 64 bytes, of which Postgres would keep the first 63, so another such name would share its schema
        long = config.schema + "_" + "x" * (63 - config.schema.length)
        tooLong <- PostgresBackend.factory[Task](config.copy(schema = long)).backend.use_.exit
        empty <- PostgresBackend.factory[Task](config.copy(schema = "")).backend.use_.exit
        created <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(
            _.use(
              _.unique(sql"SELECT count(*) FROM pg_namespace WHERE nspname LIKE ${skunk.codec.all.text}".query(int8))(
                config.schema + "%"
              )
            )
          )
      yield assertTrue(
        long.getBytes("UTF-8").length == 64,
        tooLong == Exit.fail(Defect.UnnameableSchema(long)),
        empty == Exit.fail(Defect.UnnameableSchema("")),
        created == 0L
      )
    ,
    test("a release of Grimm changes nothing in the schema as it is prepared, and migrates it once it is opened"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        running <- Handovers.opened(Store[Task](Takeovers.model, factory))
        lending = running.store.seed("ada")(Takeovers.borrowed) *>
          running.store.get(Takeovers.Popularity, "emma")
        first <- lending
        before <- structure(config)
        (prepared, second, count) <- Store
          .prepare[Task](
            Deploys.Next.model,
            ahead(config)(
              schema => s"ALTER TABLE $schema.event ADD COLUMN origin text",
              schema => s"CREATE TABLE $schema.origin (name text PRIMARY KEY)"
            )
          )
          .use: prepared =>
            for
              structure <- structure(config)
              second <- lending
              _ <- running.close
              count <- prepared.open.flatMap(_.get(Deploys.Next.Popularity, "emma"))
            yield (structure, second, count)
        after <- structure(config)
      yield assertTrue(
        prepared == before,
        List(first, second) == List(1, 2),
        count == 2,
        List("event origin text YES", "origin name text NO", s"version ${Migrations.version + 1}")
          .forall(after.contains)
      )
    ,
    test("a new schema has the tables of its release and of its read models once a store on it is prepared"):
      for
        config <- TestPostgres.fresh
        newer = ahead(config)(schema => s"ALTER TABLE $schema.event ADD COLUMN origin text")
        (prepared, count) <- Store
          .prepare[Task](Takeovers.model, newer)
          .use: prepared =>
            structure(config) <*> prepared.open.flatMap: store =>
              store.seed("ada")(Takeovers.borrowed) *> store.get(Takeovers.Popularity, "emma")
      yield assertTrue(
        List("event origin text YES", "lendings_v1 state jsonb NO", s"version ${Migrations.version + 1}")
          .forall(prepared.contains),
        count == 1
      )
    ,
    test("a migration that fails leaves the schema as it was, and nodes of the running version go on and restart"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        newer = ahead(config)(
          schema => s"ALTER TABLE $schema.event ADD COLUMN origin text",
          schema => s"ALTER TABLE $schema.event DROP COLUMN missing"
        )
        (failed, before, after, count) <- Store[Task](Takeovers.model, factory).use: store =>
          for
            before <- structure(config)
            failed <- Store[Task](Deploys.Next.model, newer, Takeovers.impatient).use_.either
            after <- structure(config)
            _ <- store.seed("ada")(Takeovers.borrowed)
            count <- Store[Task](Takeovers.model, factory).use(_.get(Takeovers.Popularity, "emma"))
          yield (failed, before, after, count)
      yield assertTrue(
        failed.left.exists { case failure: StatementFailure => failure.code.contains("42703"); case _ => false },
        after == before,
        count == 1
      )
    ,
    test("once a new version migrated, the running one is refused and can't start again, even if the build failed"):
      for
        config <- TestPostgres.fresh
        factory = PostgresBackend.factory[Task](config)
        newer = ahead(config)(schema => s"ALTER TABLE $schema.event ADD COLUMN origin text")
        (failed, refused, restarted, count) <- Store[Task](Takeovers.model, factory).use: store =>
          val lending = store.seed("ada")(Takeovers.borrowed)
          for
            _ <- lending
            failed <- Store[Task](Deploys.Next.unbuildable, newer, Takeovers.impatient).use_.either
            refused <- lending.exit
            restarted <- Store[Task](Takeovers.model, factory).use_.exit
            count <- Store[Task](Deploys.Next.model, newer).use(_.get(Deploys.Next.Popularity, "emma"))
          yield (failed, refused, restarted, count)
      yield assertTrue(
        failed.left.exists { case _: Defect.Unfoldable => true; case _ => false },
        refused == Exit.fail(Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(2))),
        restarted == Exit.fail(Defect.UnknownSchemaVersion(Migrations.version + 1, Migrations.version)),
        count == 1
      )
    ,
    test("a migration gives up on a table that is still read before any append does, and the running version goes on"):
      for
        config <- TestPostgres.fresh.map(_.copy(lockTimeout = FiniteDuration(2, SECONDS)))
        newer = ahead(config)(schema => s"ALTER TABLE $schema.event ADD COLUMN origin text")
        (refused, appended) <- Store[Task](Takeovers.model, PostgresBackend.factory[Task](config)).use: store =>
          PostgresBackend
            .pool[Task](config, size = 1)
            .use(_.use: session =>
              session.transaction.use: _ =>
                for
                  _ <- session.execute(sql"SELECT position FROM #${config.schema}.event".query(int8))
                  waiting <- Promise.make[Nothing, Unit]
                  migrating <- Deploys.interleaved(newer)(built = waiting.succeed(()))
                  starting <- Store[Task](Deploys.Next.model, migrating, Takeovers.impatient).use_.fork
                  // Long enough after the migration began that this append waits for it
                  _ <- waiting.await *> ZIO.sleep(Duration.fromMillis(300))
                  appended <- store.seed("ada")(Takeovers.borrowed).exit
                  refused <- starting.join.exit
                yield (refused, appended))
        count <- Store[Task](Deploys.Next.model, newer).use(_.get(Deploys.Next.Popularity, "emma"))
      yield assertTrue(
        refused == Exit.fail(Defect.LockTimeout(FiniteDuration(1, SECONDS))),
        appended.isSuccess,
        count == 1
      )
    ,
    test("a store starts on the tables of every release before, whichever of them those lack"):
      ZIO
        .foreach(List.range(1, Migrations.version)): version =>
          for
            config <- TestPostgres.fresh
            _ <- PostgresBackend.factory[Task](config, Migrations.all.take(version)).backend.use_
            before <- PostgresBackend.factory[Task](config).backend.use(_.outdated)
            factory = PostgresBackend.factory[Task](config)
            count <- Store[Task](Takeovers.model, factory).use: store =>
              store.seed("ada")(Takeovers.borrowed) *> store.get(Takeovers.Popularity, "emma")
            eventTypes <- factory.backend.use(_.eventTypes)
            after <- factory.backend.use(_.outdated)
            // What kept the runner lock until ADR 0066
            leased <- exists(config, "runner_lock")
          yield assertTrue(
            before,
            count == 1,
            eventTypes.map(_.name).toSet == Takeovers.events.types.map(_.name: String).toSet,
            !after,
            !leased
          )
        .map(_.reduce(_ && _))
    ,
    test("a migration keeps what failed and how long it may still be tried, and a pause, if not exactly since when"):
      val noon = java.time.Instant.parse("2027-01-01T12:00:00Z")
      val runner = RunnerId.Automation("Notify")
      val node = java.util.UUID(1, 1)
      for
        config <- TestPostgres.fresh
        // The tables as they were before ADR 0075, whose entries hold times of a clock that stood still in a pause
        _ <- PostgresBackend.factory[Task](config, Migrations.all.take(11)).backend.use_
        _ <- execute(config)(
          s"""INSERT INTO ${config.schema}.checkpoint
                (kind, name, version, position, failed_position, failure, paused_until, refusals, paused_for)
              VALUES ('automation', 'Notify', 0, 5, 5, 'Closed', '$noon', 2, '3 minutes')"""
        )
        _ <- execute(config)(
          s"""INSERT INTO ${config.schema}.entry
                (kind, name, version, key, tried, due, failures, failure, node, started)
              VALUES ('automation', 'Notify', 0, '3', '$noon', '$noon', 2, 'Closed', NULL, NULL),
                ('automation', 'Notify', 0, '4', NULL, '$noon', 0, NULL, '$node', '$noon')"""
        )
        (registration, entries) <- PostgresBackend
          .factory[Task](config)
          .backend
          .use: backend =>
            backend.takingOver(_.migrate) *>
              (backend.registry.map(_.get(runner)), backend.entries(runner, limit = None)).tupled
        at = Backend.Moment(noon, paused = java.time.Duration.ZERO)
        event = (position: Long) => Backend.Entry.Taken.Event(Position(position))
      yield assertTrue(
        registration == Some(
          Backend.Registration(
            Position(5),
            failure = None,
            Some(Backend.Pause(since = noon.minusSeconds(180), until = noon, refusals = 2)),
            pausedFor = java.time.Duration.ofMinutes(3)
          )
        ),
        entries == List(
          Backend.Entry(event(3), due = noon, Some(Backend.Entry.Failure(at, times = 2, "Closed")), start = None),
          Backend.Entry(event(4), due = noon, failure = None, Some(Backend.Entry.Start(node, at)))
        )
      )
    ,
    test("a history is imported into the tables of every release before that opened no store on them"):
      val history = fs2.Stream(
        List(Imported(Takeovers.borrowed, recorded = java.time.Instant.EPOCH, metadata = "ada"))
      )
      ZIO
        .foreach(List.range(1, Migrations.version)): version =>
          for
            config <- TestPostgres.fresh
            _ <- PostgresBackend.factory[Task](config, Migrations.all.take(version)).backend.use_
            factory = PostgresBackend.factory[Task](config)
            _ <- Import[Task](Takeovers.model, factory, since = java.time.Instant.EPOCH)(history)
            count <- Store[Task](Takeovers.model, factory).use(_.get(Takeovers.Popularity, "emma"))
          yield assertTrue(count == 1)
        .map(_.reduce(_ && _))
    ,
    test("the tables that every older release reads, on whatever a newer one left, keep their form"):
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend.factory[Task](config).backend.use_
        structure <- structure(config)
      yield assertTrue(
        structure.filter(line => line.startsWith("tenure ") || line.startsWith("meta ")) == List(
          "meta singleton boolean NO true",
          "meta version integer NO",
          "tenure number bigint NO",
          "tenure singleton boolean NO true",
          "tenure version text NO"
        )
      )
    ,
    test("a store refuses a schema that a newer release migrated, and leaves its version as it is"):
      val newer = Migrations.version + 1
      for
        config <- TestPostgres.fresh
        _ <- PostgresBackend.factory[Task](config).backend.use_
        // What a release with one more migration would have recorded
        _ <- PostgresBackend
          .pool[Task](config, config.poolSize)
          .use(_.use(_.execute(sql"UPDATE #${config.schema}.meta SET version = $int4".command)(newer)))
        first <- PostgresBackend.factory[Task](config).backend.use_.exit
        second <- PostgresBackend.factory[Task](config).backend.use_.exit
      yield assertTrue(
        first == Exit.fail(Defect.UnknownSchemaVersion(newer, Migrations.version)),
        second == first
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
