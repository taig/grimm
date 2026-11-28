package io.taig.grimm.store.postgres

import cats.Show
import cats.data.NonEmptyList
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
import io.taig.grimm.Tag
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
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

/** The backend that keeps its events in one Postgres schema, in `grimm_event`.
  *
  * An append is one transaction: it takes the store-wide advisory lock, then inserts its events with a single statement
  * that inserts nothing when its condition selects an event. A read is a series of keyset batches, each one statement
  * on a connection of its own, so no transaction stays open while a stream is consumed.
  */
final private class PostgresBackend[F[_]](sessions: Resource[F, Session[F]], config: PostgresConfig)(using
    F: Async[F]
) extends Backend[F]:
  import PostgresBackend.*

  private val table: String = s"${quote(config.schema)}.grimm_event"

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
            yield
              val positions = inserted.toMap
              NonEmptyList.fromList(ids.toList.flatMap(positions.get)).map(_.map(Position(_)))
        .map(_.toRight(Backend.Conflict))
        .recoverWith:
          case SqlState.LockNotAvailable(_) => F.raiseError(Defect.LockTimeout(config.lockTimeout))
          case SqlState.UniqueViolation(e) if e.constraintName.contains("grimm_event_id_key") =>
            duplicate(ids).flatMap(F.raiseError)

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

  /** A backend on its own pool of `config.poolSize` connections, once its schema is created and migrated. */
  def apply[F[_]](config: PostgresConfig)(using Async[F]): Resource[F, Backend[F]] =
    pool(config)
      .evalTap(_.use(migrate(_, config.schema)))
      .map(new PostgresBackend(_, config))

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
  private def migrate[F[_]](session: Session[F], name: String)(using F: Async[F]): F[Unit] =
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
