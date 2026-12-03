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
import io.taig.grimm.store.Commits
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Names
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.StoredEvent
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.trace.TracerProvider
import skunk.*
import skunk.circe.codec.all.*
import skunk.codec.all.*
import skunk.data.Arr
import skunk.data.Completion
import skunk.implicits.*

import java.nio.charset.Charset
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import scala.collection.immutable.SortedSet
import scala.concurrent.duration.FiniteDuration

/** The backend that keeps its events in one Postgres schema, in `event`, each read model version in a `<name>_v<n>`
  * table, the current one behind a `view_<name>` view, what those versions are in `read_model`, and the registry of
  * every checkpoint, each read model version's among them, in `checkpoint` (ADR 0028, ADR 0031). A version's table has
  * a column per path its lookups use, named after the path and written with the row: of the scalar its schema writes, a
  * `cube` of a point's unit vector, a `tstzrange` of a span, or `jsonb`. It has an index per lookup and index method,
  * created before the version is made current.
  *
  * It never creates an extension: acquiring it refuses, as a [[Defect.MissingExtensions]], a database that lacks one
  * its read models' indexes or columns need.
  *
  * An append is one transaction: it takes the store-wide advisory lock, then inserts its events with a single statement
  * that inserts nothing when its condition selects an event, then folds them into the inline read models' rows. A read
  * is a series of keyset batches, each one statement on a connection of its own, so no transaction stays open while a
  * stream is consumed.
  */
final private class PostgresBackend[F[_]](
    sessions: Resource[F, Session[F]],
    config: PostgresConfig,
    readModels: List[Backend.ReadModel],
    reveal: Backend.Reveal[F]
)(using F: Async[F])
    extends Backend[F]:
  import PostgresBackend.*

  private val table: String = s"${quote(config.schema)}.event"

  /** Every read model version stored. */
  private val versionTable: String = s"${quote(config.schema)}.read_model"

  /** The lease of the node that runs the store's runners. */
  private val runnerLock: String = s"${quote(config.schema)}.runner_lock"

  /** The registry of the runners' checkpoints. */
  private val checkpoints: String = s"${quote(config.schema)}.checkpoint"

  override def head: F[Position] =
    sessions.use(_.unique(sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8))).map(Position(_))

  /** One transaction that takes the store-wide lock, which waits for every append that holds it, and reads the head. */
  override def committedHead: F[Position] =
    sessions
      .use: session =>
        session.transaction.use: _ =>
          session.unique(configure)(s"${config.lockTimeout.toMillis}ms") *>
            session.unique(lock)((Lock.Append, config.schema)) *>
            session.unique(sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8))
      .map(Position(_))
      .adaptError { case SqlState.LockNotAvailable(_) => Defect.LockTimeout(config.lockTimeout) }

  /** One database transaction, which takes no store-wide lock. */
  override def transaction[A](body: Backend.Transaction[F] => F[A]): F[A] =
    sessions.use(session => session.transaction.use(_ => body(Transaction(session))))

  /** One database transaction that first takes the store-wide advisory lock, waiting for it no longer than the lock
    * timeout.
    */
  override def appending[A](body: Backend.Appending[F] => F[A]): F[A] =
    sessions
      .use: session =>
        session.transaction.use: _ =>
          session.unique(configure)(s"${config.lockTimeout.toMillis}ms") *>
            session.unique(lock)((Lock.Append, config.schema)) *>
            body(Appending(session))
      .adaptError { case SqlState.LockNotAvailable(_) => Defect.LockTimeout(config.lockTimeout) }

  /** A transaction on `session`, inside its database transaction, which can't insert events. */
  private class Transaction(session: Session[F]) extends Backend.Transaction[F]:
    override def head: F[Position] =
      session.unique(sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8)).map(Position(_))

    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]): F[List[StoredEvent]] =
      PostgresBackend.this.events(session, query, after, upTo, limit)

    override def rows(readModel: Backend.ReadModel, keys: List[List[String]]): F[List[Backend.Row]] =
      NonEmptyList.fromList(keys.distinct).fold(F.pure(Nil))(select(session, readModel, _))

    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean): F[Unit] =
      NonEmptyList.fromList(rows).traverse_(upsert(session, readModel, _, overwrite))

    override def advance(readModel: Backend.ReadModel, to: Position): F[Unit] =
      PostgresBackend.this.advance(session, readModel, to)

    /** Updating the version's row in `checkpoint` locks it, so a second move waits for the first one's commit, and then
      * compares the checkpoint it committed.
      */
    override def move(readModel: Backend.ReadModel, from: Position, to: Position): F[Boolean] =
      session
        .execute(
          sql"""UPDATE #$checkpoints SET position = $int8, failed_position = NULL, failure = NULL
                WHERE (kind, name, version) = ($runner) AND position = $int8""".command
        )((to.value, RunnerId.ReadModel(readModel.id), from.value))
        .map(_ == Completion.Update(1))

  /** A transaction on `session` that holds the store-wide lock, so it can insert events. */
  private class Appending(session: Session[F]) extends Transaction(session) with Backend.Appending[F]:
    /** One statement, which finds the ids stored already as it inserts, and inserts nothing if it finds any, so the
      * database transaction is never aborted by the unique id, and sees what this one inserted before.
      */
    override def insert(
        events: NonEmptyList[NewEvent],
        condition: Option[AppendCondition]
    ): F[Either[Backend.Conflict, NonEmptyList[StoredEvent]]] =
      val ids = events.map(_.id)
      // A repeated id would only fail the insert, so it never reaches the database
      Defect.DuplicateId.among(ids, _ => false) match
        case Some(repeated) => F.raiseError(repeated)
        case None           =>
          val statement = inserting(events, condition)
          session
            .execute(statement.fragment.query(uuid *: int8.opt))(statement.argument)
            .flatMap: found =>
              val stored = found.collect { case (id, None) => id }.toSet
              Defect.DuplicateId.among(ids, stored.contains) match
                case Some(duplicate) => F.raiseError(duplicate)
                case None            =>
                  val positions = found.collect { case (id, Some(position)) => id -> Position(position) }.toMap
                  F.pure(
                    NonEmptyList
                      .fromList(events.toList.flatMap(event => positions.get(event.id).map(event.at)))
                      .toRight(Backend.Conflict)
                  )

  override def read(query: Query, after: Position, upTo: Position): Stream[F, StoredEvent] =
    Stream.unfoldChunkEval(Option(after)):
      case None         => F.pure(None)
      case Some(cursor) =>
        sessions
          .use(events(_, query, cursor, upTo, Some(config.batchSize)))
          .map: events =>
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
          case SqlState.UniqueViolation(violation) if violation.constraintName.contains("event_id_key") =>
            duplicate(ids).flatMap(F.raiseError)

  override def get(id: ReadModel.Id, key: List[String]): F[Option[Json]] =
    readModels
      .find(_.id == id)
      .flatTraverse: readModel =>
        val statement = sql"SELECT state FROM #${table(readModel)} WHERE TRUE".apply(Void) |+|
          readModel.keys.zip(key).foldMap((column, value) => sql" AND #${quote(snake(column))} = $text".apply(value))
        sessions.use(_.option(statement.fragment.query(jsonb))(statement.argument))

  /** One statement: the rows that match every filter, each comparing the filter's column with its argument, the `n`th
    * element of one `jsonb` array, past the cursor `after`, in the lookup's order. Keys compare in the `C` collation,
    * as text columns are declared, which compares code points as [[Backend.keys]] does. `NULL` matches nothing and
    * sorts last in either direction.
    */
  override def lookup(
      id: ReadModel.Id,
      lookup: String,
      arguments: List[Json],
      after: Option[Backend.After],
      limit: Option[Int]
  ): F[List[Backend.Row]] =
    readModels
      .find(_.id == id)
      .flatMap(readModel => readModel.lookup(lookup).tupleLeft(readModel))
      .liftTo[F](IllegalStateException(s"The read model ${id.show} has no lookup $lookup"))
      .flatMap: (readModel, lookup) =>
        val conditions = lookup.filters.zipWithIndex.map: (filter, index) =>
          matches(readModel, filter, s"(request.arguments -> $index)")
        val seek = after.map(PostgresBackend.seek(readModel, lookup, _))
        // A global read model's one row has no key to order by
        val ordered = order(readModel, lookup)
        val statement =
          sql"""SELECT #${key(readModel)}, stored.state, stored.position
                FROM #${table(readModel)} stored, (SELECT $jsonb AS arguments, $jsonb AS seek) request
                WHERE #${("TRUE" :: conditions ++ seek.toList).mkString(" AND ")}
                #${if ordered.isEmpty then "" else ordered.mkString("ORDER BY ", ", ", "")}
                #${limit.fold("")(limit => s"LIMIT $limit")}""".apply(
            (
              Json.arr(arguments*),
              Json.obj(
                "ordering" -> after.flatMap(_.ordering).getOrElse(Json.Null),
                "key" -> Json.fromValues(after.toList.flatMap(_.key).map(Json.fromString))
              )
            )
          )
        sessions.use(_.execute(statement.fragment.query(rowOf))(statement.argument))

  /** Folds `appended` into the rows of every inline read model that handles them, inside the append's transaction:
    * reveals them, reads the rows they route to, folds, and upserts the rows that changed. A failing fold raises its
    * defect, which rolls the append back. The reveal pass reads keys through the key store's own pool, so the lock this
    * transaction holds never keeps it from them (ADR 0005), and an append that folds nothing reads no key.
    */
  private def fold(session: Session[F], appended: NonEmptyList[StoredEvent]): F[Unit] =
    val folding = readModels.filter(readModel => readModel.inline && appended.exists(readModel.handled))
    if folding.isEmpty then F.unit
    else
      reveal(Chunk.from(appended.toList)).flatMap: revealed =>
        folding.traverse_ : readModel =>
          fold(session, readModel, revealed.toList) *> advance(session, readModel, appended.last.position)

  /** Folds `events` into the rows of `readModel` they route to, and upserts the rows that changed. */
  private def fold(session: Session[F], readModel: Backend.ReadModel, events: List[StoredEvent]): F[Unit] =
    NonEmptyList
      .fromList(events.flatMap(readModel.routes).distinct)
      .traverse_ : keys =>
        for
          rows <- select(session, readModel, keys)
          changed <- F.fromEither(readModel.fold(rows, events))
          _ <- NonEmptyList.fromList(changed).traverse_(upsert(session, readModel, _))
        yield ()

  /** The events `query` selects after `after` and up to `upTo`, in position order, at most `limit` of them: one
    * statement on `session`.
    */
  private def events(
      session: Session[F],
      query: Query,
      after: Position,
      upTo: Position,
      limit: Option[Int]
  ): F[List[StoredEvent]] =
    val statement = reading(table, query, after, upTo, limit)
    session.execute(statement.fragment.query(row))(statement.argument)

  /** Moves the checkpoint of `readModel`'s version to `upTo`, unless it is past it already. */
  private def advance(session: Session[F], readModel: Backend.ReadModel, upTo: Position): F[Unit] =
    session
      .execute(
        sql"""UPDATE #$checkpoints SET position = greatest(position, $int8)
              WHERE (kind, name, version) = ($runner)""".command
      )((upTo.value, RunnerId.ReadModel(readModel.id)))
      .void

  override def versions: F[List[Backend.Version]] =
    sessions.use(_.execute(sql"SELECT name, version, fingerprint, current FROM #$versionTable".query(version)))

  override def register(readModel: Backend.ReadModel): F[Unit] =
    sessions.use: session =>
      session.transaction.use: _ =>
        for
          _ <- session.unique(lock)((Lock.Ddl, config.schema))
          _ <- tables(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command))
          inserted <- session.execute(
            sql"""INSERT INTO #$versionTable (name, version, fingerprint, current)
                  VALUES ($id, $text, false) ON CONFLICT DO NOTHING""".command
          )((readModel.id, readModel.fingerprint.value))
          // Only with the version it registers, so a version stored already keeps its checkpoint
          _ <- session
            .execute(
              sql"""INSERT INTO #$checkpoints (kind, name, version, position, failed_position, failure)
                    VALUES ($runner, $registration)""".command
            )((RunnerId.ReadModel(readModel.id), Backend.Registration(Position.start, failure = None)))
            .whenA(inserted == Completion.Insert(1))
        yield ()

  /** One transaction: reads at most `maxBatch` of the events `readModel` handles, moves the checkpoint from `from`,
    * clearing its failure, which takes the version's row in `checkpoint`, so catch-ups of one version take turns, then
    * reveals the events and folds them into the rows they route to. Nothing holds the store-wide lock: the fold-once
    * rule keeps an append or a rebuild racing it from folding an event twice.
    */
  override def catchUp(
      readModel: Backend.ReadModel,
      from: Position,
      upTo: Position,
      maxBatch: Int
  ): F[Option[Position]] =
    val handled = handles(readModel).map(types => Query.Items(NonEmptyList.one(QueryItem(types, Set.empty))))
    sessions.use: session =>
      session.transaction.use: _ =>
        for
          head <- session.unique(sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8))
          _ <- Commits.refusal(upTo, maxBatch, Position(head)).fold(F.unit)(F.raiseError)
          events <- handled.fold(F.pure(List.empty[StoredEvent]))(this.events(session, _, from, upTo, Some(maxBatch)))
          reached = Commits.reached(events, maxBatch, upTo)
          moved <- session.execute(
            sql"""UPDATE #$checkpoints SET position = $int8, failed_position = NULL, failure = NULL
                  WHERE (kind, name, version) = ($runner) AND position = $int8""".command
          )((reached.value, RunnerId.ReadModel(readModel.id), from.value))
          caughtUp = moved == Completion.Update(1)
          // The batch is revealed with the keys as they are now, through the key store's own pool
          _ <- reveal(Chunk.from(events)).flatMap(revealed => fold(session, readModel, revealed.toList)).whenA(caughtUp)
        yield Option.when(caughtUp)(reached)

  /** Reads, reveals and folds the rows up to the head outside any transaction, then, in one that holds the store-wide
    * lock, reveals and folds the events appended since into them and overwrites them: each holds every event up to the
    * head, so no catch-up's write may keep it.
    */
  override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]): F[Unit] =
    val within = keys.toList.toSet
    handles(readModel).traverse_ : types =>
      val query = Query.Items(
        keys.map(key => QueryItem(types, readModel.keys.zip(key).map((tagType, value) => Tag(tagType, value)).toSet))
      )
      for
        head <- this.head
        built <- read(query, Position.start, head).chunks
          .evalMap(reveal)
          .unchunks
          .compile
          .toList
          .map(readModel.fold(Nil, _, within))
          .rethrow
        _ <- sessions
          .use: session =>
            session.transaction.use: _ =>
              for
                _ <- session.unique(configure)(s"${config.lockTimeout.toMillis}ms")
                _ <- session.unique(lock)((Lock.Append, config.schema))
                tail <- events(session, query, head, Position(Long.MaxValue), limit = None)
                revealed <- reveal(Chunk.from(tail))
                folded <- F.fromEither(readModel.fold(built.map(_.row), revealed.toList, within))
                rows = (built ++ folded).map(row => row.row.key -> row).toMap.values.toList
                _ <- NonEmptyList.fromList(rows).traverse_(upsert(session, readModel, _, overwrite = true))
              yield ()
          .adaptError { case SqlState.LockNotAvailable(_) => Defect.LockTimeout(config.lockTimeout) }
      yield ()

  override def registry: F[Map[RunnerId, Backend.Registration]] =
    sessions
      .use(
        _.execute(
          sql"SELECT kind, name, version, position, failed_position, failure FROM #$checkpoints".query(registered)
        )
      )
      .map(_.toMap)

  /** One statement: an insert that does nothing on a registration, or an update or delete conditioned on the
    * checkpoint.
    */
  override def swap(id: RunnerId, from: Option[Position], next: Option[Backend.Registration]): F[Boolean] =
    Backend.unswappable(id, from, next) match
      case Some(refused) => F.raiseError(refused)
      case None          =>
        sessions.use: session =>
          (from, next) match
            case (None, Some(next)) =>
              session
                .execute(
                  sql"""INSERT INTO #$checkpoints (kind, name, version, position, failed_position, failure)
                        VALUES ($runner, $registration) ON CONFLICT DO NOTHING""".command
                )((id, next))
                .map(_ == Completion.Insert(1))
            case (Some(from), Some(next)) =>
              session
                .execute(
                  sql"""UPDATE #$checkpoints SET (position, failed_position, failure) = ($registration)
                        WHERE (kind, name, version) = ($runner) AND position = $int8""".command
                )((next, id, from.value))
                .map(_ == Completion.Update(1))
            case (Some(from), None) =>
              session
                .execute(
                  sql"DELETE FROM #$checkpoints WHERE (kind, name, version) = ($runner) AND position = $int8".command
                )((id, from.value))
                .map(_ == Completion.Delete(1))
            // Deleting what isn't there writes nothing, but holds only while nothing is
            case (None, None) =>
              session.unique(
                sql"SELECT NOT EXISTS (SELECT FROM #$checkpoints WHERE (kind, name, version) = ($runner))".query(bool)
              )(id)

  /** One statement, judging the lease at `at`, never by the database's clock: inserts the lock, or takes it over if it
    * is `node`'s or expired before `at`.
    */
  override def takeRunnerLock(node: UUID, at: Instant, lease: FiniteDuration): F[Boolean] =
    sessions
      .use(
        _.option(
          sql"""INSERT INTO #$runnerLock AS held (holder, expires)
                VALUES ($uuid, $instant)
                ON CONFLICT (singleton) DO UPDATE SET holder = excluded.holder, expires = excluded.expires
                WHERE held.holder = excluded.holder OR held.expires < $instant
                RETURNING true""".query(bool)
        )((node, at.plusNanos(lease.toNanos), at))
      )
      .map(_.isDefined)

  override def releaseRunnerLock(node: UUID): F[Unit] =
    sessions.use(_.execute(sql"DELETE FROM #$runnerLock WHERE holder = $uuid".command)(node)).void

  /** Judges the lease at `at`, as taking the lock does. */
  override def runnerLockHolder(at: Instant): F[Option[UUID]] =
    sessions.use(_.option(sql"SELECT holder FROM #$runnerLock WHERE expires >= $instant".query(uuid))(at))

  /** Under the DDL lock and in one transaction: unless `readModel`'s version is current already, creates its lookups'
    * indexes, now that its rows are built, and replaces the view, then drops every other version of its name and makes
    * this one current. Refuses, rolling all of it back, if the application's objects depend on the view or on a table
    * it drops.
    */
  override def replace(readModel: Backend.ReadModel): F[Unit] =
    val view = s"${quote(config.schema)}.${quote(Names.view(readModel))}"
    sessions.use: session =>
      session.transaction.use: _ =>
        for
          _ <- session.unique(lock)((Lock.Ddl, config.schema))
          current <- session.unique(sql"SELECT current FROM #$versionTable WHERE (name, version) = ($id)".query(bool))(
            readModel.id
          )
          others <- session.execute(
            sql"SELECT version FROM #$versionTable WHERE name = $text AND version <> $int4".query(int4)
          )((readModel.id.name, readModel.id.version))
          _ <- F.unlessA(current):
            val columns = Names.columns(readModel).map(quote).mkString(", ")
            indexes(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command)) *>
              unused(session, view) *>
              session.execute(sql"DROP VIEW IF EXISTS #$view".command) *>
              session.execute(sql"CREATE VIEW #$view AS SELECT #$columns FROM #${table(readModel)}".command)
          // Once the view no longer reads them, so it isn't among what depends on them
          _ <- others.traverse_ : other =>
            val replaced = s"${quote(config.schema)}.${quote(Names.table(readModel.id.name, other))}"
            unused(session, replaced) *>
              session.execute(sql"DROP TABLE #$replaced".command) *>
              session.execute(sql"DELETE FROM #$versionTable WHERE (name, version) = ($id)".command)(
                ReadModel.Id(readModel.id.name, other)
              ) *>
              session.execute(sql"DELETE FROM #$checkpoints WHERE (kind, name, version) = ($runner)".command)(
                RunnerId.ReadModel(ReadModel.Id(readModel.id.name, other))
              )
          // Only now that the version it replaces is gone, so the index of current versions never sees two
          _ <- session.execute(sql"UPDATE #$versionTable SET current = true WHERE (name, version) = ($id)".command)(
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
    val columns = readModel.keys.map(column => s"stored.${quote(snake(column))}")
    val key = PostgresBackend.key(readModel)
    val statement =
      if columns.isEmpty then
        sql"SELECT #$key, stored.state, stored.position FROM #${table(readModel)} stored".apply(Void)
      else
        val records = columns.indices.map(index => s"incoming.key$index").mkString(", ")
        sql"""SELECT #$key, stored.state, stored.position FROM #${table(readModel)} stored
              WHERE (#${columns.mkString(", ")}) IN (
                SELECT #$records FROM jsonb_to_recordset($jsonb) AS incoming(#${recordset(readModel.keys.size)})
              )""".apply(keyed(keys.toList))
    session.execute(statement.fragment.query(rowOf))(statement.argument)

  /** Writes `rows` of `readModel`, each only over a row whose position is below its own, the fold-once rule, unless
    * they `overwrite` what is there, as a rebuild's do. A state written as JSON `null`, such as an empty `Option`, is
    * stored as that, where `jsonb_to_recordset` would read it as SQL `NULL`.
    */
  private def upsert(
      session: Session[F],
      readModel: Backend.ReadModel,
      rows: NonEmptyList[Backend.Folded],
      overwrite: Boolean = false
  ): F[Unit] =
    val columns = readModel.keys.map(column => quote(snake(column)))
    val derived = readModel.columns.map(derived => quote(column(derived.path)))
    val selected = columns.indices.map(index => s"incoming.key$index") ++
      readModel.columns.zipWithIndex.map((derived, index) => cast(derived.holds, s"incoming.column$index"))
    val target = if columns.isEmpty then "((true))" else columns.mkString("(", ", ", ")")
    val records = rows.toList.map:
      case Backend.Folded(row, written) =>
        Json.fromFields(
          row.key.zipWithIndex.map((value, index) => s"key$index" -> Json.fromString(value)) ++
            readModel.columns.zipWithIndex.flatMap((derived, index) =>
              written.get(derived.path).map(s"column$index" -> _)
            ) ++
            List("state" -> row.state, "position" -> Json.fromLong(row.position.value))
        )
    val json = Json.arr(records*)
    val types = (recordset(columns.size) :: derived.indices.map(index => s"column$index jsonb").toList :::
      "state jsonb" :: "position bigint" :: Nil).filter(_.nonEmpty)
    val updated = ("state" :: "position" :: derived).map(column => s"$column = excluded.$column")
    val statement =
      sql"""INSERT INTO #${table(readModel)} AS stored (#${(columns ++ derived :+ "state" :+ "position").mkString(
          ", "
        )})
          SELECT #${(selected :+ "coalesce(incoming.state, 'null')" :+ "incoming.position").mkString(", ")}
          FROM jsonb_to_recordset($jsonb) AS incoming(#${types.mkString(", ")})
          ON CONFLICT #$target DO UPDATE SET #${updated.mkString(", ")}
          #${if overwrite then "" else "WHERE stored.position < excluded.position"}""".apply(json)
    session.execute(statement.fragment.command)(statement.argument).void

  private def table(readModel: Backend.ReadModel): String = PostgresBackend.table(config.schema, readModel)

  /** The condition under which a row of `readModel`, aliased `stored`, matches `filter` with the `jsonb` `argument`. */
  private def matches(readModel: Backend.ReadModel, filter: Backend.Part, argument: String): String =
    val (name, holds) = derived(readModel, filter.column)
    filter.kind match
      case io.taig.grimm.Lookup.Kind.Equal => s"stored.$name = ${cast(holds, argument)}"
      case io.taig.grimm.Lookup.Kind.Range =>
        // `x >= v AND (inclusive OR x <> v)` rather than a `CASE`, so the index serves the comparison
        def bound(side: String, operator: String) =
          val value = cast(holds, s"($argument -> '$side' -> 'value')")
          s"(coalesce(jsonb_typeof($argument -> '$side'), 'null') = 'null' OR " +
            s"(stored.$name $operator= $value AND (($argument -> '$side' ->> 'inclusive')::boolean OR stored.$name <> $value)))"
        // Unbounded on both sides, a row without a value still matches nothing
        s"stored.$name IS NOT NULL AND ${bound("lower", ">")} AND ${bound("upper", "<")}"
      case io.taig.grimm.Lookup.Kind.Contains =>
        // The GIN index serves `@>`, which also holds for an element that merely contains the argument
        s"(stored.$name @> jsonb_build_array($argument) AND " +
          s"EXISTS (SELECT FROM jsonb_array_elements(stored.$name) element WHERE element = $argument))"
      case io.taig.grimm.Lookup.Kind.Near =>
        // The GiST index serves the box around the center, the chord decides
        val box = s"cube_enlarge(${cast(Backend.Holds.Point, s"($argument -> 'center')")}, " +
          s"($argument ->> 'margin')::float8, 3)"
        s"(stored.$name <@ $box AND ${chord(s"stored.$name", argument)} <= ($argument ->> 'within')::float8)"
      case io.taig.grimm.Lookup.Kind.Overlaps =>
        def bound(side: String) = s"($argument -> '$side' ->> 'value')::timestamptz"
        def inclusive(side: String, inclusive: String, exclusive: String) =
          s"(CASE WHEN ($argument -> '$side' ->> 'inclusive')::boolean THEN '$inclusive' ELSE '$exclusive' END)"
        s"stored.$name && tstzrange(${bound("lower")}, ${bound("upper")}, " +
          s"${inclusive("lower", "[", "(")} || ${inclusive("upper", "]", ")")})"
      // An ordering is never among the filters
      case io.taig.grimm.Lookup.Kind.Ascending | io.taig.grimm.Lookup.Kind.Descending => "TRUE"

  private val rowOf: Decoder[Backend.Row] =
    (_text *: jsonb *: int8).map((key, state, position) => Backend.Row(key.flattenTo(List), state, Position(position)))

  /** The events as one `jsonb` array, inserted in order unless `condition` selects a stored event. An id that is stored
    * already lets the insert go ahead whatever the condition, so that it fails on the unique id as a defect.
    */
  private def insert(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]): AppliedFragment =
    val guard = condition.fold(AppliedFragment.empty): condition =>
      sql" WHERE NOT EXISTS (".apply(Void) |+| conflicting(table, condition) |+|
        sql") OR EXISTS (SELECT FROM #$table WHERE id = ANY(${_uuid}))".apply(Arr(events.toList.map(_.id)*))
    sql"""INSERT INTO #$table (id, type, version, tags, data, metadata, recorded)
          SELECT appended.id, appended.type, appended.version, appended.tags, appended.data, appended.metadata, appended.recorded
          FROM jsonb_to_recordset($jsonb) AS appended(
            ordinal integer, id uuid, type text, version integer, tags text[], data jsonb, metadata jsonb, recorded timestamptz
          )""".apply(records(events)) |+| guard |+|
      sql" ORDER BY appended.ordinal RETURNING id, position".apply(Void)

  /** The events as one `jsonb` array, inserted in order unless one of their ids is stored already or `condition`
    * selects a stored event. It returns each inserted id with its position, and each id stored already without one.
    */
  private def inserting(events: NonEmptyList[NewEvent], condition: Option[AppendCondition]): AppliedFragment =
    val guard = condition.foldMap: condition =>
      sql" AND NOT EXISTS (".apply(Void) |+| conflicting(table, condition) |+| sql")".apply(Void)
    sql"""WITH duplicate AS (SELECT id FROM #$table WHERE id = ANY(${_uuid})),
          inserted AS (
            INSERT INTO #$table (id, type, version, tags, data, metadata, recorded)
            SELECT appended.id, appended.type, appended.version, appended.tags, appended.data, appended.metadata, appended.recorded
            FROM jsonb_to_recordset($jsonb) AS appended(
              ordinal integer, id uuid, type text, version integer, tags text[], data jsonb, metadata jsonb, recorded timestamptz
            )
            WHERE NOT EXISTS (SELECT FROM duplicate)""".apply((Arr(events.toList.map(_.id)*), records(events))) |+|
      guard |+|
      sql""" ORDER BY appended.ordinal RETURNING id, position
          )
          SELECT id, position FROM inserted UNION ALL SELECT id, NULL FROM duplicate""".apply(Void)

  /** The events as one `jsonb` array of records, each with its `ordinal` among them. */
  private def records(events: NonEmptyList[NewEvent]): Json =
    Json.arr(
      events.toList.zipWithIndex.map((event, index) =>
        Json.obj(
          "ordinal" := index,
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

  /** A time, as the `timestamptz` that holds it to the microsecond. */
  private val instant: Encoder[Instant] = timestamptz.contramap(_.atOffset(ZoneOffset.UTC))

  /** A read model version's identity, as the `name` and `version` columns of `read_model`. */
  private val id: Encoder[ReadModel.Id] = (text *: int4).contramap(id => (id.name, id.version))

  /** A row of `read_model`. */
  private val version: Decoder[Backend.Version] =
    (text *: int4 *: text *: bool).map: (name, version, fingerprint, current) =>
      Backend.Version(ReadModel.Id(name, version), Fingerprint.stored(fingerprint), current)

  /** A runner's identity, as the `kind`, `name` and `version` columns of the registry: a read model version by its read
    * model's name and its version, the erasure runner by the fingerprint of what it erases, and an automation by its
    * name, both with version 0.
    */
  private val runner: Encoder[RunnerId] = (text *: text *: int4).contramap:
    case RunnerId.ReadModel(id)    => ("read_model", id.name, id.version)
    case RunnerId.Erasure(erasing) => ("erasure", erasing.value, 0)
    case RunnerId.Automation(name) => ("automation", name, 0)

  /** A registration, as the `position`, `failed_position` and `failure` columns of the registry. */
  private val registration: Encoder[Backend.Registration] =
    (int8 *: int8.opt *: text.opt).contramap: registration =>
      (
        registration.checkpoint.value,
        registration.failure.map(_.position.value),
        registration.failure.map(_.exception)
      )

  /** A row of the registry: the runner it registers, and its registration. */
  private val registered: Decoder[(RunnerId, Backend.Registration)] =
    (text *: text *: int4 *: int8 *: int8.opt *: text.opt).emap: (kind, name, version, position, failedAt, failure) =>
      val id = kind match
        case "read_model" => Right(RunnerId.ReadModel(ReadModel.Id(name, version)))
        case "erasure"    => Right(RunnerId.Erasure(Fingerprint.stored(name)))
        case "automation" => Right(RunnerId.Automation(name))
        case _            => Left(s"No runner is of the kind $kind")
      id.map: id =>
        id -> Backend.Registration(
          Position(position),
          (failedAt, failure).mapN((at, exception) => Backend.Failure(Position(at), exception))
        )

  /** What depends on the table or view the argument names, or on its row type, other than the view itself: views by
    * their names, anything else, such as a function returning its rows, as Postgres describes it. Nothing if there is
    * no such relation.
    */
  private val dependents: skunk.Query[String, String] =
    sql"""WITH target AS (SELECT oid, reltype FROM pg_class WHERE oid = to_regclass($text))
          SELECT DISTINCT coalesce(rewrite.ev_class::regclass::text, pg_describe_object(dependency.classid, dependency.objid, dependency.objsubid))
          FROM target
          JOIN pg_depend dependency ON dependency.deptype = 'n' AND (
            (dependency.refclassid = 'pg_class'::regclass AND dependency.refobjid = target.oid) OR
            (dependency.refclassid = 'pg_type'::regclass AND dependency.refobjid = target.reltype)
          )
          LEFT JOIN pg_rewrite rewrite ON dependency.classid = 'pg_rewrite'::regclass AND rewrite.oid = dependency.objid
          WHERE rewrite.ev_class IS DISTINCT FROM target.oid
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

  /** The statement that reads the events `query` selects from the quoted `table` after `after` and up to `upTo`, in
    * position order, at most `limit` of them.
    */
  private[postgres] def reading(
      table: String,
      query: Query,
      after: Position,
      upTo: Position,
      limit: Option[Int]
  ): AppliedFragment =
    sql"SELECT position, id, type, version, tags, data, metadata, recorded FROM #$table WHERE ".apply(Void) |+|
      selects(query) |+|
      sql" AND position > $int8 AND position <= $int8 ORDER BY position".apply((after.value, upTo.value)) |+|
      limit.foldMap(limit => sql" LIMIT $int4".apply(limit))

  /** The statement that selects the events of the quoted `table` that fail `condition`: those its query selects after
    * its position. An append inserts nothing if it selects any.
    */
  private[postgres] def conflicting(table: String, condition: AppendCondition): AppliedFragment =
    sql"SELECT FROM #$table WHERE position > $int8 AND ".apply(condition.after.value) |+| selects(condition.query)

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

  /** The event types `readModel` handles, if it handles any. */
  private def handles(readModel: Backend.ReadModel): Option[NonEmptySet[String]] =
    NonEmptySet.fromSet(SortedSet.from(readModel.handles))

  /** `name` as a quoted identifier. */
  private[postgres] def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  /** A declared name, such as a read model's or a tag type's, as a Postgres identifier. */
  private[postgres] def snake(name: String): String = Names.snake(name)

  /** The quoted table of `readModel`'s version in the schema `schema`: `<name>_v<n>`. */
  private[postgres] def table(schema: String, readModel: Backend.ReadModel): String =
    s"${quote(schema)}.${quote(Names.table(readModel))}"

  /** The column derived from the path `path` into a read model's state. */
  private[postgres] def column(path: List[String]): String = Names.column(path)

  /** The quoted name of `readModel`'s derived column at `path`, and what it holds. */
  private def derived(readModel: Backend.ReadModel, path: List[String]): (String, Backend.Holds) =
    (quote(column(path)), readModel.columns.find(_.path == path).fold(Backend.Holds.Document)(_.holds))

  /** The SQL type of a derived column that holds `holds`: text in the `C` collation, so it compares code points, a
    * date-time as a `timestamptz`, which holds its canonical text's six fraction digits exactly, a point as the `cube`
    * of its unit vector, whose coordinates are the `float8`s the store computed, and a span as a `tstzrange`.
    */
  private def columnType(holds: Backend.Holds): String = holds match
    case Backend.Holds.Text     => "text COLLATE \"C\""
    case Backend.Holds.Number   => "numeric"
    case Backend.Holds.Boolean  => "boolean"
    case Backend.Holds.Instant  => "timestamptz"
    case Backend.Holds.Point    => "cube"
    case Backend.Holds.Span     => "tstzrange"
    case Backend.Holds.Document => "jsonb"

  /** The `jsonb` expression `json` as a value of a derived column that holds `holds`, or `NULL` if it is. A date-time's
    * canonical text names its offset, so it reads the same whatever the session's time zone. A point's coordinates,
    * written as the shortest decimals that name them, are read back as exactly the same `float8`s.
    */
  private def cast(holds: Backend.Holds, json: String): String = holds match
    case Backend.Holds.Text    => s"($json #>> '{}')"
    case Backend.Holds.Number  => s"($json)::numeric"
    case Backend.Holds.Boolean => s"($json)::boolean"
    case Backend.Holds.Instant => s"($json #>> '{}')::timestamptz"
    case Backend.Holds.Point   => s"(translate(($json)::text, '[]', '()'))::cube"
    // Without bounds, a range is unbounded rather than `NULL`
    case Backend.Holds.Span =>
      s"(CASE WHEN $json IS NULL THEN NULL " +
        s"ELSE tstzrange(($json ->> 'start')::timestamptz, ($json ->> 'end')::timestamptz, '[)') END)"
    case Backend.Holds.Document => json

  /** The square of the chord between the `cube` `point` and the center of the `jsonb` circle `circle`, `[x, y, z]`
    * under `center`, computed exactly as [[io.taig.grimm.store.Sphere.chord]] computes it: three differences, three
    * squares and two sums, from the left, each its own `float8` operator, so no two of them are ever fused.
    */
  private def chord(point: String, circle: String): String =
    chord(index => s"cube_ll_coord($point, ${index + 1})", circle)

  /** The square of the chord between the point whose `index`th coordinate `coordinate` gives and the center of the
    * `jsonb` circle `circle`.
    */
  private def chord(coordinate: Int => String, circle: String): String =
    List
      .tabulate(3): index =>
        val difference = s"(${coordinate(index)} - ($circle -> 'center' ->> $index)::float8)"
        s"$difference * $difference"
      .mkString("(", " + ", ")")

  /** Whether `ordering` orders descending. */
  private def descending(ordering: Option[Backend.Part]): Boolean =
    ordering.exists(_.kind == io.taig.grimm.Lookup.Kind.Descending)

  /** What a row of `readModel`, aliased `stored`, is ordered by for `lookup`'s ordering, if it has one: its column, or
    * the chord between its point and the circle a nearness ordering takes as its argument.
    */
  private def orderedBy(readModel: Backend.ReadModel, lookup: Backend.Lookup): Option[String] =
    lookup.ordering.map: ordering =>
      val column = s"stored.${derived(readModel, ordering.column)._1}"
      lookup.measuredFrom.fold(column)(index => chord(column, s"(request.arguments -> $index)"))

  /** The order of `readModel`'s rows, aliased `stored`, for `lookup`'s ordering: what it orders by, nulls last, then
    * the keys, all in its direction. Without an ordering, the keys ascending.
    */
  private def order(readModel: Backend.ReadModel, lookup: Backend.Lookup): List[String] =
    val direction = if descending(lookup.ordering) then "DESC" else "ASC"
    orderedBy(readModel, lookup).toList.map(by => s"$by $direction NULLS LAST") ++
      readModel.keys.map(key => s"stored.${quote(snake(key))} COLLATE \"C\" $direction")

  /** The condition under which a row of `readModel`, aliased `stored`, comes past `after` in `lookup`'s order, with the
    * cursor as the `jsonb` `a.seek`. A nearness ordering's cursor is a point, `[x, y, z]`, whose chord from the center
    * the row's is compared with.
    */
  private def seek(readModel: Backend.ReadModel, lookup: Backend.Lookup, after: Backend.After): String =
    val operator = if descending(lookup.ordering) then "<" else ">"
    val keys =
      if readModel.keys.isEmpty then "FALSE"
      else
        val columns = readModel.keys.map(key => s"stored.${quote(snake(key))} COLLATE \"C\"")
        val values = readModel.keys.indices.map(index => s"(request.seek -> 'key' ->> $index)")
        s"(${columns.mkString(", ")}) $operator (${values.mkString(", ")})"
    (lookup.ordering, orderedBy(readModel, lookup)) match
      case (Some(ordering), Some(by)) =>
        val (name, holds) = derived(readModel, ordering.column)
        val value = lookup.measuredFrom.fold(cast(holds, "(request.seek -> 'ordering')")): index =>
          chord(coordinate => s"(request.seek -> 'ordering' ->> $coordinate)::float8", s"(request.arguments -> $index)")
        if after.ordering.isEmpty then s"(stored.$name IS NULL AND $keys)"
        else s"($by $operator $value OR ($by = $value AND $keys) OR stored.$name IS NULL)"
      case _ => keys

  /** The index method that serves `part`. */
  private def method(part: Backend.Part): Names.Method = Names.Method(part.kind)

  /** The columns of `lookup`'s index of `method`, a GIN or a GiST: its scalar equality columns, then the columns of the
    * parts the method serves. An equality column of `jsonb` has no operator class for `=` in either, so it is left out.
    */
  private def joined(readModel: Backend.ReadModel, lookup: Backend.Lookup, method: Names.Method): List[String] =
    val equal = lookup.filters
      .filter(_.kind == io.taig.grimm.Lookup.Kind.Equal)
      .map(filter => derived(readModel, filter.column))
      .collect { case (name, holds) if holds.scalar => name }
    val served = lookup.parts.filter(this.method(_) == method).map(part => derived(readModel, part.column)._1)
    (equal ++ served).distinct

  /** The `CREATE EXTENSION` statements of every extension `readModels` need: `btree_gin` or `btree_gist` if a GIN or a
    * GiST index joins equality columns, and `cube` for points.
    */
  private[postgres] def extensions(readModels: List[Backend.ReadModel]): List[String] =
    def joins(method: Names.Method) = readModels.exists: readModel =>
      readModel.lookups.exists: lookup =>
        val served = lookup.parts.filter(this.method(_) == method).map(_.column).distinct
        served.nonEmpty && joined(readModel, lookup, method).sizeIs > served.size
    val points = readModels.exists(_.columns.exists(_.holds == Backend.Holds.Point))
    List(
      Option.when(joins(Names.Method.Gin))("btree_gin"),
      Option.when(joins(Names.Method.Gist))("btree_gist"),
      Option.when(points)("cube")
    ).flatten

  /** The key of a row of `readModel`, aliased `stored`, as one `text[]`. */
  private def key(readModel: Backend.ReadModel): String =
    readModel.keys.map(column => s"stored.${quote(snake(column))}").mkString("ARRAY[", ", ", "]::text[]")

  /** The column list of a `jsonb_to_recordset` of `size` keys, `key0 text, key1 text, …`. */
  private def recordset(size: Int): String = List.tabulate(size)(index => s"key$index text").mkString(", ")

  /** `keys` as one `jsonb` array of records, each value under `key0`, `key1`, …. */
  private def keyed(keys: List[List[String]]): Json =
    Json.arr(
      keys.map(key => Json.fromFields(key.zipWithIndex.map((value, index) => s"key$index" -> Json.fromString(value))))*
    )

  /** How a store opens the schema `config` names: over a [[PostgresKeyStore]] on a pool of its own, and as a backend.
    */
  def factory[F[_]](config: PostgresConfig)(using Async[F]): Backend.Factory[F] =
    Backend.Factory(PostgresKeyStore(config), PostgresBackend(config, _, _))

  /** A backend on its own pool of `config.poolSize` connections, keeping the rows of `readModels`, which folds what
    * `reveal` reveals, once its schema is created and migrated. Refuses a database that lacks an extension the read
    * models need, before it creates or migrates anything.
    */
  def apply[F[_]](config: PostgresConfig, readModels: List[Backend.ReadModel], reveal: Backend.Reveal[F])(using
      Async[F]
  ): Resource[F, Backend[F]] =
    pool(config, config.poolSize)
      .evalTap(_.use(missing(_, readModels)))
      .evalTap(_.use(migrate(_, config.schema)))
      .map(new PostgresBackend(_, config, readModels, reveal))

  /** Raises [[Defect.MissingExtensions]] with a statement per extension `readModels` need that the database lacks. */
  private def missing[F[_]](session: Session[F], readModels: List[Backend.ReadModel])(using F: Async[F]): F[Unit] =
    val needed = extensions(readModels)
    session
      .execute(sql"SELECT extname::text FROM pg_extension WHERE extname = ANY(${_text})".query(text))(Arr(needed*))
      .flatMap: installed =>
        NonEmptyList
          .fromList(needed.filterNot(installed.contains).map(name => s"CREATE EXTENSION IF NOT EXISTS $name;"))
          .traverse_(statements => F.raiseError(Defect.MissingExtensions(statements)))

  /** A pool of up to `size` sessions that plan every statement for its arguments. Refuses, as a
    * [[Defect.UnnameableSchema]], a schema whose name is empty or longer than Postgres keeps whole: it would truncate
    * it, so two such names would share a schema, but not the advisory locks taken on their whole names.
    */
  private[postgres] def pool[F[_]](config: PostgresConfig, size: Int)(using
      F: Async[F]
  ): Resource[F, Resource[F, Session[F]]] =
    given TracerProvider[F] = TracerProvider.noop[F]
    given MeterProvider[F] = MeterProvider.noop[F]
    given Console[F] = silent[F]
    given Network[F] = Network.forAsync[F]
    if config.schema.isEmpty || Names.long(config.schema) then
      Resource.raiseError(Defect.UnnameableSchema(config.schema): Throwable)
    else
      Session
        .Builder[F]
        .withHost(config.host)
        .withPort(config.port)
        .withUserAndPassword(config.user, config.password)
        .withDatabase(config.database)
        .withConnectionParameters(Session.DefaultConnectionParameters + ("plan_cache_mode" -> "force_custom_plan"))
        .pooled(size)

  /** A console that prints nothing, for skunk's debug output: Grimm never logs (ADR 0009). */
  private def silent[F[_]](using F: Async[F]): Console[F] = new Console[F]:
    override def readLineWithCharset(charset: Charset): F[String] = F.pure("")
    override def print[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def println[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def error[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def errorln[A](value: A)(using Show[A]): F[Unit] = F.unit

  /** Creates the schema `name` and applies every migration it lacks, under the DDL lock, so stores that start together
    * on one schema migrate it once. Refuses a schema that a newer release migrated, leaving it as it is.
    */
  private def migrate[F[_]](session: Session[F], name: String)(using
      F: Async[F]
  ): F[Unit] =
    val schema = quote(name)
    val metaTable = s"$schema.meta"
    session.transaction.use: _ =>
      for
        _ <- session.unique(lock)((Lock.Ddl, name))
        _ <- session.execute(sql"CREATE SCHEMA IF NOT EXISTS #$schema".command)
        _ <- session.execute(sql"""CREATE TABLE IF NOT EXISTS #$metaTable (
                                     singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                                     version integer NOT NULL
                                   )""".command)
        current <- session.option(sql"SELECT version FROM #$metaTable".query(int4)).map(_.getOrElse(0))
        _ <- F.raiseWhen(current > Migrations.version)(Defect.UnknownSchemaVersion(current, Migrations.version))
        _ <- Migrations.all
          .drop(current)
          .flatten
          .traverse_(statement => session.execute(sql"#${statement(schema)}".command))
        _ <- session.execute(
          sql"""INSERT INTO #$metaTable (version) VALUES ($int4)
                ON CONFLICT (singleton) DO UPDATE SET version = excluded.version""".command
        )(Migrations.version)
      yield ()

  /** The statements that create the table of `readModel` in the schema `schema` if it doesn't exist, with a text key
    * column per kept-by tag type and a column per path its lookups use, of what it holds. Its primary key is named as
    * [[Names.primaryKey]] names it, so no name Postgres picks itself can take one a read model needs. A global
    * projection's single row is kept unique by an index on a constant.
    */
  private def tables(schema: String, readModel: Backend.ReadModel): List[String] =
    val table = PostgresBackend.table(schema, readModel)
    val columns = readModel.keys.map(column => quote(snake(column)))
    val derived = readModel.columns.map(derived => quote(column(derived.path)) + " " + columnType(derived.holds))
    val key = Names
      .primaryKey(readModel)
      .map(name => s"CONSTRAINT ${quote(name)} ${columns.mkString("PRIMARY KEY (", ", ", ")")}")
    val definition = (columns.map(_ + " text NOT NULL") ++ List("state jsonb NOT NULL", "position bigint NOT NULL") ++
      derived ++ key).mkString(", ")
    val unique = Names
      .global(readModel)
      .map: index =>
        s"CREATE UNIQUE INDEX IF NOT EXISTS ${quote(index)} ON $table ((true))"
    List(s"CREATE TABLE IF NOT EXISTS $table ($definition)") ++ unique.toList

  /** The statements that create the indexes of each lookup of `readModel` in the schema `schema` if they don't exist,
    * one per index method it needs:
    *
    *   - a B-tree over its equality columns, its range columns, its scalar ordering's column in its direction with
    *     nulls last, and then the key columns in the `C` collation its rows are ordered in, in the same direction
    *   - a GIN over its scalar equality columns, through `btree_gin`, and its membership columns
    *   - a GiST over its scalar equality columns, through `btree_gist`, and its nearness and overlap columns
    */
  private def indexes(schema: String, readModel: Backend.ReadModel): List[String] =
    val table = PostgresBackend.table(schema, readModel)
    readModel.lookups.flatMap: lookup =>
      val names = Names.indexes(readModel, lookup)
      val direction = if descending(lookup.ordering) then " DESC" else ""
      val (equal, others) =
        lookup.filters.filter(method(_) == Names.Method.Btree).partition(_.kind == io.taig.grimm.Lookup.Kind.Equal)
      val btree = ((equal ++ others).map(filter => derived(readModel, filter.column)._1).distinct ++
        lookup.ordering
          .filter(method(_) == Names.Method.Btree)
          .map(ordering => derived(readModel, ordering.column)._1 + direction + " NULLS LAST") ++
        readModel.keys.map(key => quote(snake(key)) + " COLLATE \"C\"" + direction)).mkString(", ")
      def using(name: Option[String], method: Names.Method) = name.map: name =>
        val columns = joined(readModel, lookup, method).mkString(", ")
        s"CREATE INDEX IF NOT EXISTS ${quote(name)} ON $table USING ${method.toString.toLowerCase} ($columns)"
      names.btree.map(name => s"CREATE INDEX IF NOT EXISTS ${quote(name)} ON $table ($btree)").toList ++
        using(names.gin, Names.Method.Gin) ++ using(names.gist, Names.Method.Gist)
