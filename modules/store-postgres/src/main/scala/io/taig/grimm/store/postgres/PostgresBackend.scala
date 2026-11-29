package io.taig.grimm.store.postgres

import cats.Show
import cats.data.NonEmptyList
import cats.data.NonEmptySet
import cats.effect.Async
import cats.effect.Resource
import cats.effect.std.Console
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.io.net.Network
import io.circe.Json
import io.circe.syntax.*
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Names
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.StoredEvent
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import skunk.*
import skunk.circe.codec.all.*
import skunk.codec.all.*
import skunk.data.Arr
import skunk.implicits.*

import java.nio.charset.Charset
import java.util.UUID
import scala.collection.immutable.SortedSet

/** The backend that keeps its events in one Postgres schema, in `grimm_event`, each read model version in a
  * `<name>_v<n>` table, the current one behind a `<name>` view, and the registry of those versions in
  * `grimm_read_model`. A version's table has a `jsonb` column per path its lookups filter on, named after the path and
  * written with the row, and an index per lookup, created before the version is made current.
  *
  * An append is one transaction: it takes the store-wide advisory lock, then inserts its events with a single statement
  * that inserts nothing when its condition selects an event, then folds them into the inline read models' rows. A read
  * is a series of keyset batches, each one statement on a connection of its own, so no transaction stays open while a
  * stream is consumed.
  */
final private class PostgresBackend[F[_]](
    sessions: Resource[F, Session[F]],
    config: PostgresConfig,
    readModels: List[Backend.ReadModel]
)(using F: Async[F])
    extends Backend[F]:
  import PostgresBackend.*

  private val table: String = s"${quote(config.schema)}.grimm_event"

  /** The registry of read model versions. */
  private val registry: String = s"${quote(config.schema)}.grimm_read_model"

  override def head: F[Position] =
    sessions.use(_.unique(sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8))).map(Position(_))

  override def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent] =
    def batch(cursor: Position): F[List[StoredEvent]] =
      val statement = sql"SELECT position, id, type, version, tags, data, metadata, recorded FROM #$table WHERE "
        .apply(Void) |+| selects(query) |+|
        sql" AND position > $int8 AND position <= $int8 ORDER BY position LIMIT $int4"
          .apply((cursor.value, upTo.value, config.batchSize))
      sessions.use(_.execute(statement.fragment.query(row))(statement.argument))

    Stream.unfoldChunkEval(Option(after)):
      case None         => F.pure(None)
      case Some(cursor) =>
        batch(cursor).map: events =>
          // A short batch is the last one; a full one may be followed by more
          val next = if events.size < config.batchSize then None else events.lastOption.map(_.position)
          Some(Chunk.from(events) -> next)

  override def append(
      events: NonEmptyList[NewEvent],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Position]]] =
    val ids = events.map(_.id)
    // A repeated id would only fail the insert, so it never reaches the database
    if ids.distinct.length < ids.length then duplicate(ids).flatMap(F.raiseError)
    else
      sessions
        .use: session =>
          session.transaction.use: _ =>
            for
              _ <- session.unique(configure)(s"${config.lockTimeout.toMillis}ms")
              _ <- session.unique(lock)((Lock.Append, config.schema))
              statement = insert(events, condition)
              inserted <- session.execute(statement.fragment.query(uuid *: int8))(statement.argument)
              positions = inserted.toMap
              appended = NonEmptyList.fromList(ids.toList.flatMap(positions.get)).map(_.map(Position(_)))
              _ <- appended.traverse_(appended => fold(session, events.zipWith(appended)(_.at(_))))
            yield appended
        .map(_.toRight(Backend.Conflict))
        .recoverWith:
          case SqlState.LockNotAvailable(_) => F.raiseError(Defect.LockTimeout(config.lockTimeout))
          case SqlState.UniqueViolation(e) if e.constraintName.contains("grimm_event_id_key") =>
            duplicate(ids).flatMap(F.raiseError)

  override def get(id: ReadModel.Id, key: List[String]): F[Option[Json]] =
    readModels
      .find(_.id == id)
      .flatTraverse: readModel =>
        val statement = sql"SELECT state FROM #${table(readModel)} WHERE TRUE".apply(Void) |+|
          readModel.keys.zip(key).foldMap((column, value) => sql" AND #${quote(snake(column))} = $text".apply(value))
        sessions.use(_.option(statement.fragment.query(jsonb))(statement.argument))

  /** One statement: the rows whose column of each filter equals that filter's argument, the `n`th element of one
    * `jsonb` array, ordered by their keys in the `C` collation, which compares code points as [[Backend.keys]] does.
    * `NULL` equals nothing, so a row without a value matches no argument.
    */
  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Json],
      limit: Option[Int]
  ): F[List[Backend.Row]] =
    readModels
      .find(_.id == id)
      .flatMap(readModel => readModel.lookup(lookup).tupleLeft(readModel))
      .liftTo[F](IllegalStateException(s"The read model ${id.show} has no lookup $lookup"))
      .flatMap: (readModel, lookup) =>
        val conditions = lookup.filters.zipWithIndex.map: (filter, index) =>
          filter.kind match
            case io.taig.grimm.Lookup.Kind.Equal => s"t.${quote(column(filter.column))} = (a.arguments -> $index)"
        val order = readModel.keys.map(key => s"t.${quote(snake(key))} COLLATE \"C\"")
        val statement =
          sql"""SELECT #${key(readModel)}, t.state, t.position FROM #${table(
              readModel
            )} t, (SELECT $jsonb AS arguments) a
                WHERE #${("TRUE" :: conditions).mkString(" AND ")}
                #${if order.isEmpty then "" else order.mkString("ORDER BY ", ", ", "")}
                #${limit.fold("")(limit => s"LIMIT $limit")}""".apply(Json.arr(arguments*))
        sessions.use(_.execute(statement.fragment.query(rowOf))(statement.argument))

  /** Folds `appended` into the rows of every inline read model that handles them, inside the append's transaction:
    * reads the rows they route to, folds, and upserts the rows that changed. A failing fold raises its defect, which
    * rolls the append back.
    */
  private def fold(session: Session[F], appended: NonEmptyList[StoredEvent]): F[Unit] =
    readModels
      .filter(readModel => readModel.inline && appended.exists(readModel.handled))
      .traverse_(readModel => fold(session, readModel, appended.toList, appended.last.position))

  /** Folds `events` into the rows of `readModel` they route to, upserts the rows that changed, and moves its checkpoint
    * to `upTo`.
    */
  private def fold(session: Session[F], readModel: Backend.ReadModel, events: List[StoredEvent], upTo: Position) =
    NonEmptyList
      .fromList(events.flatMap(readModel.routes).distinct)
      .traverse_ : keys =>
        for
          rows <- select(session, readModel, keys)
          changed <- F.fromEither(readModel.fold(rows, events))
          _ <- NonEmptyList.fromList(changed).traverse_(upsert(session, readModel, _))
        yield ()
      .productR(advance(session, readModel, upTo))

  /** Moves the checkpoint of `readModel`'s version to `upTo`, unless it is past it already. */
  private def advance(session: Session[F], readModel: Backend.ReadModel, upTo: Position): F[Unit] =
    session
      .execute(
        sql"UPDATE #$registry SET position = greatest(position, $int8) WHERE (name, version) = ($id)".command
      )((upTo.value, readModel.id))
      .void

  override def versions: F[List[Backend.Version]] =
    sessions.use(
      _.execute(sql"SELECT name, version, fingerprint, position, current FROM #$registry".query(version))
    )

  override def register(readModel: Backend.ReadModel): F[Unit] =
    sessions.use: session =>
      session.transaction.use: _ =>
        for
          _ <- session.unique(lock)((Lock.Ddl, config.schema))
          _ <- tables(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command))
          _ <- session.execute(
            sql"""INSERT INTO #$registry (name, version, fingerprint, position, current)
                  VALUES ($id, $text, 0, false) ON CONFLICT DO NOTHING""".command
          )((readModel.id, readModel.fingerprint.value))
        yield ()

  /** Reads the events after the checkpoint in batches, each on a connection of its own, and folds each batch in a
    * transaction of its own that moves the checkpoint to its last event. Nothing holds the store-wide lock: the
    * fold-once rule keeps an append racing it from folding an event twice.
    */
  override def catchUp(readModel: Backend.ReadModel, upTo: Position): F[Unit] =
    val handled = NonEmptySet.fromSet(SortedSet.from(readModel.handles)).map(types => QueryItem(types, Set.empty))
    for
      checkpoint <- sessions.use(
        _.unique(sql"SELECT position FROM #$registry WHERE (name, version) = ($id)".query(int8))(readModel.id)
      )
      _ <- handled
        .fold(Stream.empty)(item => read(Query.Items(NonEmptyList.one(item)), Position(checkpoint), upTo))
        .chunks
        .evalMap: batch =>
          batch.last.traverse_ : last =>
            sessions.use(session => session.transaction.use(_ => fold(session, readModel, batch.toList, last.position)))
        .compile
        .drain
      _ <- sessions.use(advance(_, readModel, upTo))
    yield ()

  /** Under the DDL lock and in one transaction: unless `readModel`'s version is current already, creates its lookups'
    * indexes, now that its rows are built, and replaces the view, then drops every other version of its name and makes
    * this one current. Refuses, rolling all of it back, if the application's objects depend on the view or on a table
    * it drops.
    */
  override def replace(readModel: Backend.ReadModel): F[Unit] =
    val view = s"${quote(config.schema)}.${quote(snake(readModel.id.name))}"
    sessions.use: session =>
      session.transaction.use: _ =>
        for
          _ <- session.unique(lock)((Lock.Ddl, config.schema))
          current <- session.unique(sql"SELECT current FROM #$registry WHERE (name, version) = ($id)".query(bool))(
            readModel.id
          )
          others <- session.execute(
            sql"SELECT version FROM #$registry WHERE name = $text AND version <> $int4".query(int4)
          )((readModel.id.name, readModel.id.version))
          _ <- F.unlessA(current):
            val columns = (readModel.keys.map(column => quote(snake(column))) ++ List("state", "position") ++
              readModel.columns.map(path => quote(column(path)))).mkString(", ")
            indexes(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command)) *>
              unused(session, view) *>
              session.execute(sql"DROP VIEW IF EXISTS #$view".command) *>
              session.execute(sql"CREATE VIEW #$view AS SELECT #$columns FROM #${table(readModel)}".command)
          // Once the view no longer reads them, so it isn't among what depends on them
          _ <- others.traverse_ : other =>
            val replaced = PostgresBackend.table(config.schema, readModel.id.name, other)
            unused(session, replaced) *>
              session.execute(sql"DROP TABLE #$replaced".command) *>
              session.execute(sql"DELETE FROM #$registry WHERE (name, version) = ($id)".command)(
                ReadModel.Id(readModel.id.name, other)
              )
          // Only now that the version it replaces is gone, so the index of current versions never sees two
          _ <- session.execute(sql"UPDATE #$registry SET current = true WHERE (name, version) = ($id)".command)(
            readModel.id
          )
        yield ()

  /** Raises [[Defect.InUse]] if anything depends on the quoted `relation`, so it is never dropped from under them. */
  private def unused(session: Session[F], relation: String): F[Unit] =
    session
      .execute(PostgresBackend.dependents)(relation)
      .flatMap(found => NonEmptyList.fromList(found).traverse_(found => F.raiseError(Defect.InUse(relation, found))))

  /** The rows of `readModel` at `keys`. */
  private def select(
      session: Session[F],
      readModel: Backend.ReadModel,
      keys: NonEmptyList[List[String]]
  ): F[List[Backend.Row]] =
    val columns = readModel.keys.map(column => s"t.${quote(snake(column))}")
    val key = PostgresBackend.key(readModel)
    val statement =
      if columns.isEmpty then sql"SELECT #$key, t.state, t.position FROM #${table(readModel)} t".apply(Void)
      else
        val records = columns.indices.map(index => s"r.k$index").mkString(", ")
        sql"""SELECT #$key, t.state, t.position FROM #${table(readModel)} t
              WHERE (#${columns.mkString(", ")}) IN (
                SELECT #$records FROM jsonb_to_recordset($jsonb) AS r(#${recordset(readModel.keys.size)})
              )""".apply(keyed(keys.toList))
    session.execute(statement.fragment.query(rowOf))(statement.argument)

  /** Writes `rows` of `readModel`, each only over a row whose position is below its own: the fold-once rule. */
  private def upsert(session: Session[F], readModel: Backend.ReadModel, rows: NonEmptyList[Backend.Folded]): F[Unit] =
    val columns = readModel.keys.map(column => quote(snake(column)))
    val derived = readModel.columns.map(path => quote(column(path)))
    val selected = columns.indices.map(index => s"r.k$index") ++ derived.indices.map(index => s"r.c$index")
    val target = if columns.isEmpty then "((true))" else columns.mkString("(", ", ", ")")
    val records = rows.toList.map:
      case Backend.Folded(row, written) =>
        Json.fromFields(
          row.key.zipWithIndex.map((value, index) => s"k$index" -> Json.fromString(value)) ++
            readModel.columns.zipWithIndex.flatMap((path, index) => written.get(path).map(s"c$index" -> _)) ++
            List("state" -> row.state, "position" -> Json.fromLong(row.position.value))
        )
    val json = Json.arr(records*)
    val types = (recordset(columns.size) :: derived.indices.map(index => s"c$index jsonb").toList :::
      "state jsonb" :: "position bigint" :: Nil).filter(_.nonEmpty)
    val updated = ("state" :: "position" :: derived).map(column => s"$column = excluded.$column")
    val statement =
      sql"""INSERT INTO #${table(readModel)} AS t (#${(columns ++ derived :+ "state" :+ "position").mkString(", ")})
          SELECT #${(selected :+ "r.state" :+ "r.position").mkString(", ")}
          FROM jsonb_to_recordset($jsonb) AS r(#${types.mkString(", ")})
          ON CONFLICT #$target DO UPDATE SET #${updated.mkString(", ")}
          WHERE t.position < excluded.position""".apply(json)
    session.execute(statement.fragment.command)(statement.argument).void

  private def table(readModel: Backend.ReadModel): String = PostgresBackend.table(config.schema, readModel)

  private val rowOf: Decoder[Backend.Row] =
    (_text *: jsonb *: int8).map((key, state, position) => Backend.Row(key.flattenTo(List), state, Position(position)))

  /** The events as one `jsonb` array, inserted in order unless `condition` selects a stored event. An id that is stored
    * already lets the insert go ahead whatever the condition, so that it fails on the unique id as a defect.
    */
  private def insert(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]): AppliedFragment =
    val rows = Json.arr(
      events.toList.zipWithIndex.map((event, index) =>
        Json.obj(
          "n" := index,
          "id" := event.id,
          "type" := event.eventType,
          "version" := event.version,
          "tags" := event.tags.map(_.show),
          "data" := event.data,
          "metadata" := event.metadata,
          "recorded" := event.recorded
        )
      )*
    )
    val guard = condition.fold(AppliedFragment.empty): condition =>
      sql" WHERE NOT EXISTS (SELECT FROM #$table WHERE position > $int8 AND ".apply(condition.after.value) |+|
        selects(condition.query) |+|
        sql") OR EXISTS (SELECT FROM #$table WHERE id = ANY(${_uuid}))".apply(Arr(events.toList.map(_.id)*))
    sql"""INSERT INTO #$table (id, type, version, tags, data, metadata, recorded)
          SELECT e.id, e.type, e.version, e.tags, e.data, e.metadata, e.recorded
          FROM jsonb_to_recordset($jsonb) AS e(
            n integer, id uuid, type text, version integer, tags text[], data jsonb, metadata jsonb, recorded timestamptz
          )""".apply(rows) |+| guard |+| sql" ORDER BY e.n RETURNING id, position".apply(Void)

  /** The first of `ids` that is stored already or repeated among them. Asked on a connection of its own, after the
    * append rolled back or before it began.
    */
  private def duplicate(ids: NonEmptyList[UUID]): F[Defect.DuplicateId] =
    sessions
      .use(_.execute(sql"SELECT id FROM #$table WHERE id = ANY(${_uuid})".query(uuid))(Arr(ids.toList*)))
      .map(stored => Defect.DuplicateId.among(ids, stored.toSet).getOrElse(Defect.DuplicateId(ids.head)))

object PostgresBackend:
  /** The first keys of the two-int advisory locks a store takes, each with `hashtext` of its schema as the second. */
  private[postgres] object Lock:
    val Append: Int = 0x6772696d
    val Ddl: Int = 0x6772696e

  private val configure: skunk.Query[String, (String, String)] =
    sql"SELECT set_config('lock_timeout', $text, true), set_config('plan_cache_mode', 'force_custom_plan', true)"
      .query(text *: text)

  private[postgres] val lock: skunk.Query[(Int, String), Boolean] =
    sql"SELECT true FROM pg_advisory_xact_lock($int4, hashtext($text))".query(bool)

  /** A read model version's identity, as the `name` and `version` columns of the registry. */
  private val id: Encoder[ReadModel.Id] = (text *: int4).contramap(id => (id.name, id.version))

  /** A row of the registry. */
  private val version: Decoder[Backend.Version] =
    (text *: int4 *: text *: int8 *: bool).map: (name, version, fingerprint, position, current) =>
      Backend.Version(ReadModel.Id(name, version), Fingerprint.stored(fingerprint), Position(position), current)

  /** What depends on the table or view the argument names, or on its row type, other than the view itself: views by
    * their names, anything else, such as a function returning its rows, as Postgres describes it. Nothing if there is
    * no such relation.
    */
  private val dependents: skunk.Query[String, String] =
    sql"""WITH target AS (SELECT oid, reltype FROM pg_class WHERE oid = to_regclass($text))
          SELECT DISTINCT coalesce(r.ev_class::regclass::text, pg_describe_object(d.classid, d.objid, d.objsubid))
          FROM target
          JOIN pg_depend d ON d.deptype = 'n' AND (
            (d.refclassid = 'pg_class'::regclass AND d.refobjid = target.oid) OR
            (d.refclassid = 'pg_type'::regclass AND d.refobjid = target.reltype)
          )
          LEFT JOIN pg_rewrite r ON d.classid = 'pg_rewrite'::regclass AND r.oid = d.objid
          WHERE r.ev_class IS DISTINCT FROM target.oid
          ORDER BY 1""".query(text)

  private val row: Decoder[StoredEvent] =
    (int8 *: uuid *: text *: int4 *: _text *: jsonb *: jsonb *: timestamptz).map:
      (position, id, eventType, version, tags, data, metadata, recorded) =>
        StoredEvent(
          Position(position),
          id,
          eventType,
          version,
          tags.flattenTo(List).map(Tag.parse),
          data,
          metadata,
          recorded.toInstant
        )

  /** The events `query` selects: one `(type = ANY … AND tags @> …)` group per item. */
  private def selects(query: Query): AppliedFragment = query match
    case Query.All          => sql"TRUE".apply(Void)
    case Query.Items(items) =>
      sql"(".apply(Void) |+| items.map(group).reduceLeft(_ |+| sql" OR ".apply(Void) |+| _) |+| sql")".apply(Void)

  private def group(item: QueryItem): AppliedFragment =
    val types = sql"(type = ANY(${_text})".apply(Arr(item.types.toSortedSet.toList*))
    // Every event carries the empty set of tags, so there is nothing to ask the index
    if item.tags.isEmpty then types |+| sql")".apply(Void)
    else types |+| sql" AND tags @> ${_text})".apply(Arr(item.tags.toList.map(_.show).sorted*))

  /** `name` as a quoted identifier. */
  private def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  /** A declared name, such as a read model's or a tag type's, as a Postgres identifier. */
  private[postgres] def snake(name: String): String = Names.snake(name)

  /** The quoted table of `readModel`'s version in the schema `schema`: `<name>_v<n>`. */
  private[postgres] def table(schema: String, readModel: Backend.ReadModel): String =
    table(schema, readModel.id.name, readModel.id.version)

  /** The quoted table of the version `version` of the read model `name` in the schema `schema`. */
  private def table(schema: String, name: String, version: Int): String =
    s"${quote(schema)}.${quote(s"${snake(name)}_v$version")}"

  /** The column derived from the path `path` into a read model's state. */
  private[postgres] def column(path: List[String]): String = Names.column(path)

  /** The key of a row of `readModel`, aliased `t`, as one `text[]`. */
  private def key(readModel: Backend.ReadModel): String =
    readModel.keys.map(column => s"t.${quote(snake(column))}").mkString("ARRAY[", ", ", "]::text[]")

  /** The column list of a `jsonb_to_recordset` of `n` keys, `k0 text, k1 text, …`. */
  private def recordset(n: Int): String = List.tabulate(n)(index => s"k$index text").mkString(", ")

  /** `keys` as one `jsonb` array of records, each value under `k0`, `k1`, …. */
  private def keyed(keys: List[List[String]]): Json =
    Json.arr(keys.map(key => Json.fromFields(key.zipWithIndex.map((v, index) => s"k$index" -> Json.fromString(v))))*)

  /** A backend on its own pool of `config.poolSize` connections, keeping the rows of `readModels`, once its schema is
    * created and migrated.
    */
  def apply[F[_]](config: PostgresConfig, readModels: List[Backend.ReadModel])(using
      Async[F]
  ): Resource[F, Backend[F]] =
    pool(config)
      .evalTap(_.use(migrate(_, config.schema)))
      .map(new PostgresBackend(_, config, readModels))

  /** A pool of up to `config.poolSize` sessions that plan every statement for its arguments. */
  private[postgres] def pool[F[_]](config: PostgresConfig)(using Async[F]): Resource[F, Resource[F, Session[F]]] =
    given TracerProvider[F] = TracerProvider.noop[F]
    given MeterProvider[F] = MeterProvider.noop[F]
    given Console[F] = silent[F]
    given Network[F] = Network.forAsync[F]
    Session
      .Builder[F]
      .withHost(config.host)
      .withPort(config.port)
      .withUserAndPassword(config.user, config.password)
      .withDatabase(config.database)
      .withConnectionParameters(Session.DefaultConnectionParameters + ("plan_cache_mode" -> "force_custom_plan"))
      .pooled(config.poolSize)

  /** A console that prints nothing, for skunk's debug output: Grimm never logs (ADR 0009). */
  private def silent[F[_]](using F: Async[F]): Console[F] = new Console[F]:
    override def readLineWithCharset(charset: Charset): F[String] = F.pure("")
    override def print[A](a: A)(using Show[A]): F[Unit] = F.unit
    override def println[A](a: A)(using Show[A]): F[Unit] = F.unit
    override def error[A](a: A)(using Show[A]): F[Unit] = F.unit
    override def errorln[A](a: A)(using Show[A]): F[Unit] = F.unit

  /** Creates the schema `name` and applies every migration it lacks, under the DDL lock, so stores that start together
    * on one schema migrate it once. Refuses a schema that a newer release migrated, leaving it as it is.
    */
  private def migrate[F[_]](session: Session[F], name: String)(using
      F: Async[F]
  ): F[Unit] =
    val schema = quote(name)
    val meta = s"$schema.grimm_meta"
    session.transaction.use: _ =>
      for
        _ <- session.unique(lock)((Lock.Ddl, name))
        _ <- session.execute(sql"CREATE SCHEMA IF NOT EXISTS #$schema".command)
        _ <- session.execute(sql"""CREATE TABLE IF NOT EXISTS #$meta (
                                     singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                                     version integer NOT NULL
                                   )""".command)
        current <- session.option(sql"SELECT version FROM #$meta".query(int4)).map(_.getOrElse(0))
        _ <- F.raiseWhen(current > Migrations.version)(Defect.UnknownSchemaVersion(current, Migrations.version))
        _ <- Migrations.all
          .drop(current)
          .flatten
          .traverse_(statement => session.execute(sql"#${statement(schema)}".command))
        _ <- session.execute(
          sql"INSERT INTO #$meta (version) VALUES ($int4) ON CONFLICT (singleton) DO UPDATE SET version = excluded.version".command
        )(Migrations.version)
      yield ()

  /** The statements that create the table of `readModel` in the schema `schema` if it doesn't exist, with a text key
    * column per kept-by tag type and a `jsonb` column per path its lookups filter on. A global projection's single row
    * is kept unique by an index on a constant.
    */
  private def tables(schema: String, readModel: Backend.ReadModel): List[String] =
    val table = PostgresBackend.table(schema, readModel)
    val columns = readModel.keys.map(column => quote(snake(column)))
    val derived = readModel.columns.map(path => quote(column(path)) + " jsonb")
    val definition = (columns.map(_ + " text NOT NULL") ++ List("state jsonb NOT NULL", "position bigint NOT NULL") ++
      derived ++ Option.when(columns.nonEmpty)(columns.mkString("PRIMARY KEY (", ", ", ")"))).mkString(", ")
    val unique = Option.when(columns.isEmpty):
      val index = quote(s"${snake(readModel.id.name)}_v${readModel.id.version}_global")
      s"CREATE UNIQUE INDEX IF NOT EXISTS $index ON $table ((true))"
    List(s"CREATE TABLE IF NOT EXISTS $table ($definition)") ++ unique.toList

  /** The statements that create an index per lookup of `readModel` in the schema `schema` if it doesn't exist: one
    * B-tree, the only index method an equality needs, over the lookup's columns in the order of its filters, then the
    * key columns in the `C` collation its rows are ordered in.
    */
  private def indexes(schema: String, readModel: Backend.ReadModel): List[String] =
    readModel.lookups.map: lookup =>
      val index = quote(Names.index(readModel, lookup))
      val columns = lookup.filters.map(filter => quote(column(filter.column))).distinct ++
        readModel.keys.map(key => quote(snake(key)) + " COLLATE \"C\"")
      s"CREATE INDEX IF NOT EXISTS $index ON ${PostgresBackend.table(schema, readModel)} (${columns.mkString(", ")})"
