package io.taig.grimm.store.postgres

import cats.Show
import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Ref
import cats.effect.Resource
import cats.effect.std.Console
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.SignallingRef
import fs2.io.net.Network
import io.circe.Json
import io.circe.syntax.*
import io.taig.grimm.Comparison
import io.taig.grimm.Limits
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.QueryItem
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag
import io.taig.grimm.store.AppendCondition
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Backlog
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Names
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.StoredEvent
import io.taig.grimm.store.Tagging
import io.taig.grimm.store.TenureNumber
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
import scala.concurrent.duration.FiniteDuration

/** The backend that keeps its events in one Postgres schema, in `event`, each read model version in a `<name>_v<n>`
  * table, the current one behind a `view_<name>` view, what those versions are in `read_model`, the registry of every
  * checkpoint, each read model version's among them, in `checkpoint` (ADR 0028, ADR 0031), what the runners started and
  * aren't done with in `entry` (ADR 0065), the tagging of each event type in `event_type` (ADR 0048), and the tenure of
  * the application version that holds it in `tenure` (ADR 0056). A version's table has a column per path its lookups
  * use, named after the path and written with the row: of the scalar its schema writes, a `cube` of a point's unit
  * vector, a `tstzrange` of a span, a `tsvector` of the beginnings of texts, or `jsonb`. It has an index per lookup and
  * index method, created before the version is made current, which holds a text by its first characters and `jsonb` by
  * its hash, so a value of any length fits it (ADR 0039).
  *
  * Acquiring it creates its own tables in a schema that has none, and never changes those that are there: a takeover
  * migrates them (ADR 0059). It never creates an extension either: acquiring it refuses, as a
  * [[Defect.MissingExtensions]], a database that lacks one its read models' indexes or columns need.
  *
  * A transaction is one database transaction, and an appending one first takes the store-wide advisory lock, under
  * which an insert is a single statement that inserts nothing when its condition selects an event. A read is a series
  * of keyset batches, each one statement on a connection of its own, so no transaction stays open while a stream is
  * consumed.
  */
final private class PostgresBackend[F[_]](
    sessions: Resource[F, Session[F]],
    config: PostgresConfig,
    readModels: List[Backend.ReadModel],
    migrations: List[Migrations.Migration]
)(using F: Async[F])
    extends Backend[F]:
  import PostgresBackend.*

  private val table: String = s"${quote(config.schema)}.event"

  /** Every read model version stored. */
  private val versionTable: String = s"${quote(config.schema)}.read_model"

  /** The registry of the runners' checkpoints. */
  private val checkpoints: String = s"${quote(config.schema)}.checkpoint"

  /** What the runners started and aren't done with. */
  private val entryTable: String = s"${quote(config.schema)}.entry"

  /** The tagging of every event type. */
  private val eventTypeTable: String = s"${quote(config.schema)}.event_type"

  /** The tenure that holds the store, in one row. */
  private val tenureTable: String = s"${quote(config.schema)}.tenure"

  /** The position of the last event, or 0 while there is none. */
  private val last: skunk.Query[Void, Long] = sql"SELECT coalesce(max(position), 0) FROM #$table".query(int8)

  override val head: F[Position] = sessions.use(_.unique(last)).map(Position(_))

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
          session.unique(configure)(milliseconds(config.lockTimeout)) *>
            session.unique(lock)((Lock.Append, config.schema)) *>
            body(Appending(session))
      .adaptError(timedOut(config.lockTimeout))

  /** Asks whether the store-wide lock is free, again and again, as [[vacated]] does. */
  override def idle: F[Unit] =
    sessions
      .use: session =>
        session.unique(tryAlone)((Lock.Append, config.schema)).flatTap(session.unique(pause).unlessA(_))
      .flatMap(idle.unlessA(_))

  /** One database transaction that takes the tenure lock and then the store-wide advisory lock, waiting for each no
    * longer than an append waits for the second. An appending transaction holds that one, any other one that read the
    * tenure shares the first, and neither takes both, so they never wait for each other in a circle.
    *
    * The first one may be held for long, by a runner in the middle of a batch or by a process that froze in it, and
    * only other runners wait along. Every append waits once it asks for the second. So once it has both, it waits for
    * any other lock only half as long, and fails with a [[Defect.LockTimeout]] before the first append does: the
    * application's own SQL may read a view or a table that it replaces or drops for as long as it wants.
    */
  override def takingOver[A](body: Backend.TakingOver[F] => F[A]): F[A] =
    val patience = config.lockTimeout / 2
    sessions
      .use: session =>
        session.transaction.use: _ =>
          val locking = session.unique(configure)(milliseconds(config.lockTimeout)) *>
            session.unique(lock)((Lock.Tenure, config.schema)) *>
            session.unique(lock)((Lock.Append, config.schema)) *>
            session.unique(configure)(milliseconds(patience))
          locking.adaptError(timedOut(config.lockTimeout)) *> body(TakingOver(session))
      .adaptError(timedOut(patience))

  /** A connection of its own, whose session holds the node's advisory locks. One of the pool goes back between two
    * transactions, and if the pool has only one, nothing else could run while it is held.
    *
    * Connected anew, the node has the store open as before, so it occupies its tenure again at once.
    */
  override def node(id: UUID, version: Fingerprint): Resource[F, Backend.Node[F]] =
    for
      occupied <- Resource.eval(Ref.of[F, Option[TenureNumber]](None))
      connection <- NodeConnection[F](config, id)(link => occupied.get.flatMap(_.traverse_(occupying(link, _))))
    yield Node(id, version, connection, occupied)

  /** Whoever asks whether the tenure is occupied takes this lock alone, but only for that one statement, so this never
    * waits for longer.
    */
  private def occupying(link: NodeConnection.Link[F], tenure: TenureNumber): F[Unit] =
    link.session.unique(sharing)((Lock.Occupancy, inTenure(config.schema, tenure))).void

  /** The node `id` of the application version `version` whose locks are those of its `connection`, and which `occupied`
    * a tenure, if it did.
    *
    * It holds two locks for the right to build: one that any other node asks for, and one that is named after its
    * version, which tells the others whose node it is.
    */
  private class Node(
      override val id: UUID,
      version: Fingerprint,
      connection: NodeConnection[F],
      occupied: Ref[F, Option[TenureNumber]]
  ) extends Backend.Node[F]:
    private val builds: NodeConnection.Named = (Lock.Build, config.schema)

    private val named: NodeConnection.Named = (Lock.Builder, builder(config.schema, version))

    /** Asks once more if another node has the right, but its version's lock is free, or isn't its own: between the two,
      * that node may have given it up, and yet another one taken it.
      */
    override val takeBuild: F[Backend.Builder] = connection.ask: link =>
      asking(link).flatMap:
        case Backend.Builder.Other => asking(link)
        case builder               => F.pure(builder)

    /** Whoever asks whose node builds shares the version's lock, so two that ask at once never take each other for it.
      */
    private def asking(link: NodeConnection.Link[F]): F[Backend.Builder] = F.uncancelable: _ =>
      link
        .holds(builds)
        .ifM(F.pure(true), link.take(builds).flatTap(link.session.unique(taken)(named).whenA(_)))
        .ifM(
          F.pure(Backend.Builder.Self),
          link.session.unique(tryShared)(named).map(if _ then Backend.Builder.Other else Backend.Builder.Sibling)
        )

    /** Asks again and again instead of waiting for the lock in Postgres, as a statement that waits can't be cancelled.
      * The pause between is Postgres's own, so it takes no clock. If the connection is lost meanwhile, the next one
      * asks.
      */
    override def awaitBuild(accepted: Backend.Builder => Boolean): F[Backend.Builder] =
      takeBuild.flatMap: builder =>
        if accepted(builder) then F.pure(builder)
        else connection.use(_.session.unique(pause)).void.voidError *> awaitBuild(accepted)

    /** Gives up the version's lock first, so that no other node of it takes this one for a node that builds. */
    override val endBuild: F[Unit] = F.uncancelable: _ =>
      connection.use: link =>
        link.holds(builds).flatMap((link.session.unique(NodeConnection.unlock)(named) *> link.release(builds)).whenA(_))

    override def occupy(tenure: TenureNumber): F[Unit] =
      occupied.set(Some(tenure)) *> connection.ask(occupying(_, tenure))

    /** Once the lock is taken, it is given up on the same connection, as another one never had it. */
    override def runnerLock(tenure: TenureNumber): Resource[F, Option[Backend.RunnerLock[F]]] =
      val named = (Lock.Runners, inTenure(config.schema, tenure))
      Resource
        .makeFull[F, Option[NodeConnection.Link[F]]](poll =>
          poll(connection.connected) *> connection.use(link => link.take(named).map(Option.when(_)(link)))
        )(_.traverse_(_.release(named).voidError))
        .map(_.map(link => Backend.RunnerLock(link.lost)))

    override val appended: Stream[F, Unit] = Stream.eval(connection.ask(_.pure[F])).flatMap(_.appended)

  override def occupied(tenure: TenureNumber): F[Boolean] = sessions.use(occupied(_, tenure))

  /** Takes the lock that the nodes in the tenure share, for itself and only if it is free. That is a transaction of its
    * own, so it gives the lock up again as it ends.
    */
  private def occupied(session: Session[F], tenure: TenureNumber): F[Boolean] =
    session.unique(tryAlone)((Lock.Occupancy, inTenure(config.schema, tenure))).map(!_)

  /** Asks again and again, as [[Backend.Node.awaitBuild]] does, each time on a connection that it gives back. */
  override def vacated(tenure: TenureNumber): F[Unit] =
    sessions
      .use(session => occupied(session, tenure).flatTap(session.unique(pause).whenA(_)))
      .flatMap(vacated(tenure).whenA(_))

  override val format: Int = migrations.size

  override val outdated: F[Boolean] = sessions.use(stored(_, config.schema, format)).map(_.exists(_ < format))

  /** A transaction of its own, as [[Transaction.tenure]] reads it. */
  override val tenure: F[Option[Backend.Tenure]] =
    sessions.use: session =>
      session.transaction.use(_ => session.unique(shared)((Lock.Tenure, config.schema)) *> recognized(session))

  /** A transaction on `session`, inside its database transaction, which can't insert events. */
  private class Transaction(session: Session[F]) extends Backend.Transaction[F]:
    /** Shares the tenure lock, which a takeover holds alone, until the transaction ends, and only then reads the
      * tenure, so it finds the one that a takeover it waited for began.
      */
    override def tenure: F[Option[Backend.Tenure]] =
      session.unique(shared)((Lock.Tenure, config.schema)) *> tenured(session)

    override val head: F[Position] =
      session.unique(last).map(Position(_))

    override def events(query: Query, after: Position, upTo: Position, limit: Option[Int]): F[List[StoredEvent]] =
      PostgresBackend.this.events(session, query, after, upTo, limit)

    override def rows(
        selections: NonEmptyList[(Backend.ReadModel, List[List[String]])]
    ): F[Map[ReadModel.Id, List[Backend.Row]]] =
      select(session, selections)

    override def write(readModel: Backend.ReadModel, rows: List[Backend.Folded], overwrite: Boolean): F[Unit] =
      NonEmptyList
        .fromList(rows)
        .traverse_ : rows =>
          val statement = upserting(readModel, rows, overwrite)
          session.execute(statement.fragment.command)(statement.argument)

    /** One statement, however many read models there are: it moves their checkpoints, and beside that, upserts the rows
      * of each one that has any, which are in a table of their own.
      */
    override def advance(folded: NonEmptyList[(Backend.ReadModel, List[Backend.Folded])], to: Position): F[Unit] =
      val upserts = folded.toList
        .collect { case (readModel, row :: rows) =>
          upserting(readModel, NonEmptyList(row, rows), overwrite = false)
        }
        .zipWithIndex
        .map((upsert, index) => sql"upserted#${index.toString} AS (".apply(Void) |+| upsert |+| void")")
      val versions = folded.toList.map((readModel, _) => RunnerId.ReadModel(readModel.id))
      val statement = NonEmptyList.fromList(upserts).foldMap(_.foldSmash(void"WITH ", void", ", void" ")) |+|
        sql"""UPDATE #$checkpoints SET position = greatest(position, $int8)
              WHERE (kind, name, version) IN (${runner.values.list(versions)})""".apply((to.value, versions))
      session.execute(statement.fragment.command)(statement.argument).void

    /** Updating the version's row in `checkpoint` locks it, so a second move waits for the first one's commit, and then
      * compares the checkpoint it committed.
      */
    override def move(readModel: Backend.ReadModel, from: Position, to: Position): F[Boolean] =
      session
        .execute(
          sql"""UPDATE #$checkpoints SET position = $int8, failed_since = NULL, failed_position = NULL, failure = NULL,
                  resumed = NULL
                WHERE (kind, name, version) = ($runner) AND position = $int8""".command
        )((to.value, RunnerId.ReadModel(readModel.id), from.value))
        .map(_ == Completion.Update(1))

    /** One statement. `jsonb_each` returns the names in one order, so of two nodes that record at once, one waits for
      * the other, and never each for a row of the other's.
      */
    override def record(taggings: Map[String, Tagging]): F[Unit] =
      session
        .execute(
          sql"""INSERT INTO #$eventTypeTable (name, tags) SELECT key, value FROM jsonb_each($jsonb)
                ON CONFLICT (name) DO UPDATE SET tags = excluded.tags""".command
        )(taggings.asJson)
        .void

    /** Under the DDL lock, so the tables of a version are created once. */
    override def register(readModel: Backend.ReadModel): F[Unit] =
      for
        _ <- session.unique(lock)((Lock.Ddl, config.schema))
        others <- others(session, readModel)
        _ <- unused(session, view(readModel), besides = view(readModel))
        _ <- others.traverse_(other => unused(session, table(other), besides = view(readModel)))
        _ <- tables(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command))
        inserted <- session.execute(
          sql"""INSERT INTO #$versionTable (name, version, fingerprint, current)
                VALUES ($versionId, $text, false) ON CONFLICT DO NOTHING""".command
        )((readModel.id, readModel.fingerprint.value))
        // Only with the version it registers, so a version stored already keeps its checkpoint
        _ <- session
          .execute(
            sql"""INSERT INTO #$checkpoints (kind, name, version, #$registrationColumns)
                  VALUES ($runner, $registration)""".command
          )((RunnerId.ReadModel(readModel.id), Backend.Registration(Position.start, failure = None)))
          .whenA(inserted == Completion.Insert(1))
      yield ()

    /** One statement: an insert that does nothing on a registration, or an update or delete conditioned on what it
      * replaces. Either waits for another one on the same registration to commit, and then compares what that one
      * wrote.
      */
    override def swap(
        id: RunnerId,
        from: Option[Backend.Registration],
        next: Option[Backend.Registration]
    ): F[Boolean] =
      Backend.unswappable(id, from, next) match
        case Some(refused) => F.raiseError(refused)
        case None          =>
          (from, next) match
            case (None, Some(next)) =>
              session
                .execute(
                  sql"""INSERT INTO #$checkpoints
                          (kind, name, version, #$registrationColumns)
                        VALUES ($runner, $registration) ON CONFLICT DO NOTHING""".command
                )((id, next))
                .map(_ == Completion.Insert(1))
            case (Some(from), Some(next)) =>
              session
                .execute(
                  sql"""UPDATE #$checkpoints
                        SET (#$registrationColumns) = ($registration)
                        WHERE (kind, name, version) = ($runner)
                          AND (#$registrationColumns)
                            IS NOT DISTINCT FROM ($registration)""".command
                )((next, id, from))
                .map(_ == Completion.Update(1))
            case (Some(from), None) =>
              session
                .execute(
                  sql"""DELETE FROM #$checkpoints
                        WHERE (kind, name, version) = ($runner)
                          AND (#$registrationColumns)
                            IS NOT DISTINCT FROM ($registration)""".command
                )((id, from))
                .map(_ == Completion.Delete(1))
            // Deleting what isn't there writes nothing, but holds only while nothing is
            case (None, None) =>
              session.unique(
                sql"SELECT NOT EXISTS (SELECT FROM #$checkpoints WHERE (kind, name, version) = ($runner))".query(bool)
              )(id)

    /** Waits for another transaction that wrote the entry to end. */
    override def writeEntry(runner: RunnerId, entry: Backend.Entry): F[Boolean] =
      session
        .execute(
          sql"""INSERT INTO #$entryTable
                  (kind, name, version, key, #$entryStateColumns)
                VALUES (${PostgresBackend.runner}, $entryKey, ${PostgresBackend.entryState})
                ON CONFLICT (kind, name, version, key) DO NOTHING""".command
        )((runner, entry.key, entry))
        .map(_ == Completion.Insert(1))

    /** One statement, which waits for another one on the same entry to commit, and then compares what that one wrote.
      */
    override def swapEntry(runner: RunnerId, from: Backend.Entry, next: Option[Backend.Entry]): F[Boolean] =
      next match
        case Some(next) =>
          session
            .execute(
              sql"""UPDATE #$entryTable SET (#$entryStateColumns) = (${PostgresBackend.entryState})
                    WHERE (kind, name, version) = (${PostgresBackend.runner}) AND key = $entryKey
                      AND (#$entryStateColumns) IS NOT DISTINCT FROM (${PostgresBackend.entryState})""".command
            )((next, runner, from.key, from))
            .map(_ == Completion.Update(1))
        case None =>
          session
            .execute(
              sql"""DELETE FROM #$entryTable
                    WHERE (kind, name, version) = (${PostgresBackend.runner}) AND key = $entryKey
                      AND (#$entryStateColumns) IS NOT DISTINCT FROM (${PostgresBackend.entryState})""".command
            )((runner, from.key, from))
            .map(_ == Completion.Delete(1))

    override def deleteEntry(runner: RunnerId, taken: Backend.Entry.Taken): F[Boolean] =
      session
        .execute(
          sql"""DELETE FROM #$entryTable
                WHERE (kind, name, version) = (${PostgresBackend.runner}) AND key = $entryKey
                  AND position IS NOT DISTINCT FROM ${int8.opt}""".command
        )((runner, Backend.Entry.Key.of(taken), PostgresBackend.rowPosition(taken)))
        .map(_ == Completion.Delete(1))

    override def deleteEntries(runner: RunnerId): F[Unit] =
      session
        .execute(
          sql"DELETE FROM #$entryTable WHERE (kind, name, version) = (${PostgresBackend.runner})".command
        )(runner)
        .void

    /** Takes no DDL lock, which a node that starts would wait for as long as this takes: only the one that builds the
      * version creates its indexes.
      */
    override def index(readModel: Backend.ReadModel): F[Unit] =
      indexes(config.schema, readModel).traverse_(statement => session.execute(sql"#$statement".command))

    /** Under the DDL lock, and only if deleting its row in `read_model` finds the version, not current. */
    override def discard(id: ReadModel.Id): F[Unit] =
      for
        _ <- session.unique(lock)((Lock.Ddl, config.schema))
        deleted <- session.execute(
          sql"DELETE FROM #$versionTable WHERE (name, version) = ($versionId) AND NOT current".command
        )(id)
        _ <- drop(session, id).whenA(deleted == Completion.Delete(1))
      yield ()

  /** A transaction on `session` that holds the store-wide lock, so it can insert events. */
  private class Appending(session: Session[F]) extends Transaction(session) with Backend.Appending[F]:
    /** One statement: a takeover takes the store-wide lock, too, so none commits while this transaction holds it. */
    override val tenure: F[Option[Backend.Tenure]] = tenured(session)

    /** Locks `checkpoint` against every write until the transaction ends, and only then reads it, so what another one
      * registered before the lock was taken is in it. Reads of it go on.
      */
    override val registry: F[Map[RunnerId, Backend.Registration]] =
      session.execute(sql"LOCK TABLE #$checkpoints IN SHARE MODE".command) *> registrations(session)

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

  /** A transaction on `session` that holds the store-wide lock and the tenure lock, so no other one that read the
    * tenure runs.
    */
  private class TakingOver(session: Session[F]) extends Transaction(session) with Backend.TakingOver[F]:
    override val tenure: F[Option[Backend.Tenure]] = recognized(session)

    /** Under the DDL lock, as a new schema is created under it as well. */
    override val migrate: F[Unit] =
      session.unique(lock)((Lock.Ddl, config.schema)) *>
        stored(session, config.schema, format).flatMap(version =>
          migrating(session, config.schema, migrations, from = version.getOrElse(0))
        )

    override val versions: F[List[Backend.Version]] = storedVersions(session)

    override val eventTypes: F[List[Backend.EventType]] = recorded(session)

    override val registry: F[Map[RunnerId, Backend.Registration]] = registrations(session)

    /** Under the DDL lock: replaces the view, then drops every other version of its name and makes this one current.
      * Refuses if the application's objects depend on the view or on a table it drops.
      */
    override def replace(readModel: Backend.ReadModel): F[Unit] =
      val columns = Names.columns(readModel).map(quote).mkString(", ")
      for
        _ <- session.unique(lock)((Lock.Ddl, config.schema))
        others <- others(session, readModel)
        _ <- unused(session, view(readModel), besides = view(readModel))
        _ <- session.execute(sql"DROP VIEW IF EXISTS #${view(readModel)}".command)
        _ <- session.execute(sql"CREATE VIEW #${view(readModel)} AS SELECT #$columns FROM #${table(readModel)}".command)
        // Once the view no longer reads them, so it isn't among what depends on them
        _ <- others.traverse_ : other =>
          session.execute(sql"DELETE FROM #$versionTable WHERE (name, version) = ($versionId)".command)(other) *>
            drop(session, other)
        // Only now that the version it replaces is gone, so the index of current versions never sees two
        _ <- session.execute(
          sql"UPDATE #$versionTable SET current = true WHERE (name, version) = ($versionId)".command
        )(
          readModel.id
        )
      yield ()

    /** One statement over every version stored. */
    override def maintain(readModels: List[Backend.ReadModel]): F[Unit] =
      session
        .execute(
          sql"""UPDATE #$versionTable
                SET maintained = current AND (name, version) IN (SELECT * FROM unnest(${_text}, ${_int4}))""".command
        )((Arr(readModels.map(_.id.name)*), Arr(readModels.map(_.id.version)*)))
        .void

    override def begin(version: Fingerprint): F[Backend.Tenure] =
      session
        .unique(
          sql"""INSERT INTO #$tenureTable AS ended (number, version) VALUES (1, $text)
                ON CONFLICT (singleton) DO UPDATE SET number = ended.number + 1, version = excluded.version
                RETURNING number""".query(int8)
        )(version.value)
        .map(number => Backend.Tenure(TenureNumber(number), version))

  /** The tenure that holds the store: one statement on `session`. */
  private def tenured(session: Session[F]): F[Option[Backend.Tenure]] =
    session.option(sql"SELECT number, version FROM #$tenureTable".query(PostgresBackend.tenure))

  /** The tenure that holds the store, as [[tenured]] reads it, or none if the schema's tables are from before there was
    * any.
    */
  private def recognized(session: Session[F]): F[Option[Backend.Tenure]] =
    session.unique(exists)((config.schema, "tenure")).ifM(tenured(session), F.pure(None))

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

  /** One statement, so every row is as of the one snapshot it reads. */
  override def rows(id: ReadModel.Id, keys: List[List[String]]): F[List[Backend.Row]] =
    readModels
      .find(_.id == id)
      .fold(F.pure(Nil)): readModel =>
        sessions.use(select(_, NonEmptyList.one(readModel -> keys))).map(_.getOrElse(id, Nil))

  /** One statement: the rows that match every filter, each comparing the filter's column with its argument, the `n`th
    * element of one `jsonb` array, past the cursor `after`, in the lookup's order. A filter that is left out is no part
    * of the statement, so Postgres plans without it. Keys compare in the `C` collation, as text columns are declared,
    * which compares code points as [[Backend.keys]] does. `NULL` sorts last in either direction and matches nothing,
    * but for a filter by what a row doesn't hold.
    */
  override def lookup(search: Backend.Search, after: Option[Backend.After], limit: Option[Int]): F[List[Backend.Row]] =
    F.fromEither(Backend.declared(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, lookup) =>
        val seek = after.map(PostgresBackend.seek(readModel, lookup, _))
        val statement =
          sql"""SELECT #${key(readModel)}, stored.state, stored.position
                FROM #${table(readModel)} stored, (SELECT $jsonb AS arguments, $jsonb AS seek) request
                WHERE #${(matches(readModel, lookup, search.arguments) :: seek.toList).mkString(" AND ")}
                #${ordered(readModel, lookup)}
                #${limit.fold("")(limit => s"LIMIT $limit")}""".apply(
            (
              PostgresBackend.encoded(lookup, search.arguments),
              Json.obj(
                "orderings" -> Json.fromValues(after.toList.flatMap(_.orderings).map(_.getOrElse(Json.Null))),
                "key" -> Json.fromValues(after.toList.flatMap(_.key).map(Json.fromString))
              )
            )
          )
        sessions.use(_.execute(statement.fragment.query(rowOf))(statement.argument))

  /** One statement, over the rows that [[lookup]] finds with the same arguments, in the same order. Postgres reads the
    * rows in the index's order, past those that wait, and stops once it has as many as it may have. Only those are
    * joined with their entries.
    *
    * `IS NOT TRUE` keeps Postgres from making a join of the `EXISTS`. It would look up the entry of each row that
    * waits. As it is, it hashes the entries that wait once, unless they are too many to be held in memory.
    */
  override def startable(
      search: Backend.Search,
      runner: RunnerId,
      at: Instant,
      limit: Int
  ): F[List[Backend.Startable]] =
    F.fromEither(Backend.declared(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, lookup) =>
        val statement =
          sql"""SELECT #${key(readModel)}, stored.state, stored.position, #$entryColumns
                FROM (
                  SELECT stored.*
                  FROM #${table(readModel)} stored
                    CROSS JOIN (SELECT $jsonb AS arguments) request
                  WHERE #${matches(readModel, lookup, search.arguments)}
                    AND EXISTS (
                      SELECT FROM #$entryTable entry
                      WHERE (entry.kind, entry.name, entry.version) = (${PostgresBackend.runner})
                        AND entry.key = to_jsonb(#${key(readModel)})
                        AND entry.position = stored.position
                        AND entry.due > ${PostgresBackend.instant}
                    ) IS NOT TRUE
                  #${ordered(readModel, lookup)}
                  LIMIT $int4
                ) stored
                  LEFT JOIN #$entryTable entry
                    ON (entry.kind, entry.name, entry.version) = (${PostgresBackend.runner})
                      AND entry.key = to_jsonb(#${key(readModel)})
                #${ordered(readModel, lookup)}""".query(rowOf *: PostgresBackend.entry.opt)
        sessions
          .use(_.execute(statement)((PostgresBackend.encoded(lookup, search.arguments), runner, at, limit, runner)))
          .map(_.map(Backend.Startable(_, _)))

  /** One statement, over the rows that [[lookup]] finds with the same arguments, in the same order. It answers one row,
    * whose array holds the keys one after the other: a row of its own for each costs far more than what is in it. A
    * global read model's one row has a key without a value, so whether it is there says it all.
    */
  override def keys(search: Backend.Search): F[List[List[String]]] =
    F.fromEither(Backend.declared(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, declared) =>
        if readModel.keys.isEmpty then
          count(search.readModel, search.lookup, List(search.arguments))
            .map(_.flatMap(count => List.fill(count.toInt)(Nil)))
        else
          val statement =
            sql"""SELECT array(
                    SELECT #${key(readModel)}
                    FROM #${table(readModel)} stored, (SELECT $jsonb AS arguments) request
                    WHERE #${matches(readModel, declared, search.arguments)}
                    #${ordered(readModel, declared)}
                  )""".query(_text)
          sessions
            .use(_.unique(statement)(PostgresBackend.encoded(declared, search.arguments)))
            .map(_.flattenTo(List).grouped(readModel.keys.size).toList)

  /** One statement, so every count is as of the one snapshot it reads, over the rows that [[lookup]] finds with the
    * same arguments. Those that leave out the same filters are counted by one query. It answers one row, whose array
    * holds the counts one query after the other, for the reason [[keys]] does.
    */
  override def count(id: ReadModel.Id, lookup: String, arguments: List[List[Option[Json]]]): F[List[Long]] =
    F.fromEither(Backend.declared(readModels, id, lookup))
      .flatMap: (readModel, lookup) =>
        arguments.zipWithIndex
          .groupByNel((arguments, _) => arguments.map(_.isDefined))
          .values
          .toList
          .toNel
          .fold(F.pure(Nil)): alike =>
            val counts = alike.zipWithIndex
              .map((arguments, query) => counting(readModel, lookup, query, arguments.map(_._1)))
              .intercalate(void" UNION ALL ")
            val statement =
              void"SELECT array_agg(counted.count ORDER BY counted.query, counted.index) FROM (" |+| counts |+|
                void") counted (query, index, count)"
            sessions
              .use(_.unique(statement.fragment.query(_int8))(statement.argument))
              .map(_.flattenTo(List).zip(alike.toList.flatMap(_.toList.map(_._2))).sortBy(_._2).map(_._1))

  /** The query for how many rows of `readModel` `lookup` matches with each of `arguments`, which all leave out the same
    * filters, each count after the number of the `query` and the index of its arguments. Those that are alone are given
    * on their own and not in a list, which the planner takes for a hundred of any kind: it then knows how many rows
    * they match.
    */
  private def counting(
      readModel: Backend.ReadModel,
      lookup: Backend.Lookup,
      query: Int,
      arguments: NonEmptyList[List[Option[Json]]]
  ): AppliedFragment =
    val requests = arguments match
      case NonEmptyList(arguments, Nil) =>
        sql"(SELECT 1::bigint AS index, $jsonb AS arguments) request".apply(PostgresBackend.encoded(lookup, arguments))
      case several =>
        sql"jsonb_array_elements($jsonb) WITH ORDINALITY request (arguments, index)"
          .apply(Json.fromValues(several.toList.map(PostgresBackend.encoded(lookup, _))))
    sql"""SELECT #${query.toString}, request.index, (
            SELECT count(*) FROM #${table(readModel)} stored
            WHERE #${matches(readModel, lookup, arguments.head)}
          ) FROM """.apply(Void) |+| requests

  /** One statement, over the rows that [[lookup]] would find with the same arguments, which the filters narrow down
    * before anything is counted. Each row's elements are grouped on their own first, so that one counts once for an
    * element however often its array repeats it. An element is given in the form that comes first as text, which only
    * the zeros of its numbers decide between.
    */
  override def countPer(search: Backend.Search): F[List[Backend.Counted]] =
    F.fromEither(Backend.counting(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, lookup, counting) =>
        val per = s"stored.${derived(readModel, counting.per)._1}"
        val highest = counting.highest.fold("NULL::jsonb"): path =>
          val (name, holds) = derived(readModel, path)
          PostgresBackend.highest(holds, s"stored.$name")
        val statement =
          sql"""SELECT min(held.form)::jsonb, count(*), #$highest
                FROM #${table(readModel)} stored, (SELECT $jsonb AS arguments) request, LATERAL (
                  SELECT element.value, min(element.value::text COLLATE "C") AS form
                  FROM jsonb_array_elements(#$per) element
                  GROUP BY element.value
                ) held
                WHERE #${matches(readModel, lookup, search.arguments)}
                GROUP BY held.value""".query(jsonb *: int8 *: jsonb.opt)
        sessions
          .use(_.execute(statement)(PostgresBackend.encoded(lookup, search.arguments)))
          .map(_.map(Backend.Counted(_, _, _)))

  /** One statement, over the rows that [[lookup]] would find at any time with the same arguments, in up to two groups:
    * those that are due and those that are due later. `OFFSET 0` keeps Postgres from reading the time out of the
    * arguments again for each row, which took most of the statement's time.
    */
  override def backlog(search: Backend.Search): F[Backlog] =
    F.fromEither(Backend.timed(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, lookup, timed) =>
        val (name, holds) = derived(readModel, lookup.filters(timed).column)
        val at = PostgresBackend.cast(holds, s"(request.arguments -> $timed)")
        val statement =
          sql"""SELECT stored.#$name <= given.at, count(*), min(stored.#$name)
                FROM #${table(readModel)} stored, (SELECT $jsonb AS arguments) request,
                  LATERAL (SELECT #$at AS at OFFSET 0) given
                WHERE #${matches(readModel, lookup, search.arguments.updated(timed, None))}
                GROUP BY 1""".query(bool *: PostgresBackend.backlogged)
        sessions
          .use(_.execute(statement)(PostgresBackend.encoded(lookup, search.arguments)))
          .map(_.toMap)
          .map(rows => Backlog(due = rows.get(true), later = rows.get(false)))

  /** One statement, whose answer holds the backlog, how many entries failed and wait, and an entry in each of its rows.
    * It has one row without an entry if there is none. It reads the entries first, and finds the row of each by its
    * key, so that the rows are read only once otherwise, as by [[backlog]], however many of them have an entry.
    */
  override def workload(
      search: Backend.Search,
      runner: RunnerId,
      attempts: Int,
      at: Instant,
      limit: Int
  ): F[Backend.Workload] =
    F.fromEither(Backend.timed(readModels, search.readModel, search.lookup))
      .flatMap: (readModel, lookup, timed) =>
        val (name, holds) = derived(readModel, lookup.filters(timed).column)
        val time = PostgresBackend.cast(holds, s"(request.arguments -> $timed)")
        val rows = matches(readModel, lookup, search.arguments.updated(timed, None))
        val statement =
          sql"""WITH request AS (SELECT $jsonb AS arguments),
                entered AS (
                  SELECT #$entryColumns, entry.failures >= $int4 AS exhausted
                  FROM #$entryTable entry
                    JOIN #${table(readModel)} stored ON #${enters(readModel)} AND entry.position = stored.position
                    CROSS JOIN request
                  WHERE (entry.kind, entry.name, entry.version) = (${PostgresBackend.runner}) AND #$rows
                ),
                backlog AS (
                  SELECT
                    count(*) FILTER (WHERE stored.#$name <= given.at) AS due,
                    min(stored.#$name) FILTER (WHERE stored.#$name <= given.at) AS first_due,
                    count(*) FILTER (WHERE stored.#$name > given.at) AS later,
                    min(stored.#$name) FILTER (WHERE stored.#$name > given.at) AS first_later
                  FROM #${table(readModel)} stored, request, LATERAL (SELECT #$time AS at OFFSET 0) given
                  WHERE #$rows
                    AND NOT EXISTS (
                      SELECT FROM entered entry
                      WHERE #${enters(readModel)} AND (entry.node IS NOT NULL OR entry.due > ${PostgresBackend.instant})
                    )
                )
                SELECT backlog.due, backlog.first_due, backlog.later, backlog.first_later,
                  waiting.others, waiting.exhausted, #$entryColumns
                FROM backlog
                  CROSS JOIN (
                    SELECT count(*) FILTER (WHERE NOT exhausted) AS others, count(*) FILTER (WHERE exhausted) AS exhausted
                    FROM entered WHERE #$waits
                  ) waiting
                  LEFT JOIN (
                    SELECT * FROM entered WHERE NOT #$waits
                    UNION ALL (${most("NOT exhausted")})
                    UNION ALL (${most("exhausted")})
                  ) entry ON TRUE"""
            .query(PostgresBackend.backlog *: int8 *: int8 *: PostgresBackend.entry.opt)
        sessions
          .use(
            _.execute(statement)(
              (PostgresBackend.encoded(lookup, search.arguments), attempts, runner, at, limit, limit)
            )
          )
          .flatMap: rows =>
            val (givingUp, others) = rows.flatMap(_._4).partition(_.exhausted(attempts))
            rows.headOption
              .map: (backlog, waiting, exhausted, _) =>
                Backend.Workload(
                  backlog,
                  attempts = Backend.Attempts.of(others, waiting),
                  givingUp = Backend.Attempts.of(givingUp, waiting = exhausted)
                )
              .liftTo[F](IllegalStateException("The workload of a job has no row"))

  /** The condition under which an entry of `readModel`, aliased `entry`, is of the row aliased `stored`, by its key. */
  private def enters(readModel: Backend.ReadModel): String =
    val conditions = readModel.keys.zipWithIndex.map: (key, index) =>
      s"(entry.key ->> $index) = stored.${quote(snake(key))}"
    ("TRUE" :: conditions).mkString("(", " AND ", ")")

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

  override val versions: F[List[Backend.Version]] = sessions.use(storedVersions)

  /** Every read model version stored: one statement on `session`. */
  private def storedVersions(session: Session[F]): F[List[Backend.Version]] =
    session.execute(sql"SELECT name, version, fingerprint, current, maintained FROM #$versionTable".query(version))

  override val registry: F[Map[RunnerId, Backend.Registration]] = sessions.use(registrations)

  /** Every registration in the registry: one statement on `session`. */
  private def registrations(session: Session[F]): F[Map[RunnerId, Backend.Registration]] =
    session
      .execute(
        sql"""SELECT kind, name, version, #$registrationColumns
              FROM #$checkpoints""".query(registered)
      )
      .map(_.toMap)

  override def entries(runner: RunnerId, limit: Option[Int]): F[List[Backend.Entry]] =
    sessions.use(
      _.execute(
        sql"""SELECT #$entryColumns FROM #$entryTable entry
              WHERE (kind, name, version) = (${PostgresBackend.runner})
              ORDER BY due, key LIMIT ${int8.opt}""".query(entry)
      )((runner, limit.map(_.toLong)))
    )

  /** One statement, whose answer holds how many entries failed and wait, and an entry in each of its rows. It has one
    * row without an entry if there is none.
    */
  override def attempts(runner: RunnerId, limit: Int): F[Backend.Attempts] =
    sessions
      .use:
        _.execute(
          sql"""WITH entered AS (
                  SELECT #$entryColumns FROM #$entryTable entry
                  WHERE (kind, name, version) = (${PostgresBackend.runner})
                )
                SELECT waiting.count, #$entryColumns
                FROM (SELECT count(*) FROM entered WHERE #$waits) waiting
                  LEFT JOIN (
                    SELECT * FROM entered WHERE NOT #$waits
                    UNION ALL (${most("TRUE")})
                  ) entry ON TRUE""".query(int8 *: PostgresBackend.entry.opt)
        )((runner, limit))
      .map(rows => Backend.Attempts.of(rows.flatMap(_._2), waiting = rows.headOption.fold(0L)(_._1)))

  override val eventTypes: F[List[Backend.EventType]] = sessions.use(recorded)

  /** Every event type whose tagging was recorded, by one statement on `session`, so its tagging and whether there is an
    * event of it are as of one snapshot. The first type from an event type's name on is that name only if there is an
    * event of it. Asked for that way, Postgres probes the index on `type` and `position` once per event type. For a
    * plain `EXISTS`, it reads the whole table for each event type that has no event, if the table holds events of a few
    * types only.
    */
  private def recorded(session: Session[F]): F[List[Backend.EventType]] =
    session.execute(
      sql"""SELECT name, tags, name IS NOT DISTINCT FROM
              (SELECT event.type FROM #$table event WHERE event.type >= name ORDER BY event.type LIMIT 1)
            FROM #$eventTypeTable""".query(eventType)
    )

  /** Finds the session that has the lock, which Postgres shows by the name of its node's connection. */
  override val runnerLockHolder: F[Option[UUID]] =
    sessions.use: session =>
      tenured(session).flatMap:
        _.flatTraverse: held =>
          session
            .option(holding)((Lock.Runners, inTenure(config.schema, held.number)))
            .map(_.flatMap(NodeConnection.identified))

  /** The versions stored of `readModel`'s name besides its own. */
  private def others(session: Session[F], readModel: Backend.ReadModel): F[List[ReadModel.Id]] =
    session.execute(
      sql"SELECT name, version FROM #$versionTable WHERE name = $text AND version <> $int4".query(versionId)
    )((readModel.id.name, readModel.id.version))

  /** Drops the table of the read model version `id` and its registration, unless the application's objects depend on
    * it.
    */
  private def drop(session: Session[F], id: ReadModel.Id): F[Unit] =
    unused(session, table(id), besides = table(id)) *>
      session.execute(sql"DELETE FROM #$checkpoints WHERE (kind, name, version) = ($runner)".command)(
        RunnerId.ReadModel(id)
      ) *>
      session.execute(sql"DROP TABLE #${table(id)}".command).void

  /** Raises [[Defect.InUse]] if anything depends on the quoted `relation` `besides` the quoted view of that name, so it
    * is never dropped from under them.
    */
  private def unused(session: Session[F], relation: String, besides: String): F[Unit] =
    session
      .execute(PostgresBackend.dependents)((relation, besides))
      .flatMap(found => NonEmptyList.fromList(found).traverse_(found => F.raiseError(Defect.InUse(relation, found))))

  /** The rows that `selections` select, of each read model at the keys beside it, each once, by the read model's id:
    * one statement, however many read models and keys there are. Each row comes after the index of its read model among
    * those that have keys.
    */
  private def select(
      session: Session[F],
      selections: NonEmptyList[(Backend.ReadModel, List[List[String]])]
  ): F[Map[ReadModel.Id, List[Backend.Row]]] =
    val selected = selections.filter((_, keys) => keys.nonEmpty).zipWithIndex
    if selected.isEmpty then F.pure(Map.empty)
    else
      val statement = selected
        .map { case ((readModel, keys), index) => selecting(index, readModel, keys) }
        .intercalate(void" UNION ALL ")
      session
        .execute(statement.fragment.query(int4 *: rowOf))(statement.argument)
        .map: rows =>
          val found = rows.groupMap(_._1)(_._2)
          selected.flatMap { case ((readModel, _), index) => found.get(index).tupleLeft(readModel.id) }.toMap

  /** The query for the rows of `readModel` at `keys`, each once and after `index`, with one `text[]` per key column as
    * its arguments. The planner counts an array's elements, as it doesn't a `jsonb`'s, so it finds a single key through
    * the primary key, whatever the size of the table.
    */
  private def selecting(index: Int, readModel: Backend.ReadModel, keys: List[List[String]]): AppliedFragment =
    val columns = readModel.keys.map(column => s"stored.${quote(snake(column))}")
    val rows =
      sql"SELECT #${index.toString}, #${key(readModel)}, stored.state, stored.position FROM #${table(readModel)} stored"
        .apply(Void)
    // A global read model's one row has no key to find it by
    if columns.isEmpty then rows
    else
      rows |+| sql" WHERE (#${columns.mkString(", ")}) IN (SELECT * FROM ".apply(Void) |+|
        keys.transpose.map(values => sql"${_text}".apply(Arr(values*))).foldSmash(void"unnest(", void", ", void"))")

  /** The command that writes `rows` of `readModel`, each only over a row whose position is below its own, the fold-once
    * rule, unless they `overwrite` what is there. A state written as JSON `null`, such as an empty `Option`, is stored
    * as that, where `jsonb_to_recordset` would read it as SQL `NULL`.
    */
  private def upserting(
      readModel: Backend.ReadModel,
      rows: NonEmptyList[Backend.Folded],
      overwrite: Boolean
  ): AppliedFragment =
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
    sql"""INSERT INTO #${table(readModel)} AS stored (#${(columns ++ derived :+ "state" :+ "position").mkString(", ")})
          SELECT #${(selected :+ "coalesce(incoming.state, 'null')" :+ "incoming.position").mkString(", ")}
          FROM jsonb_to_recordset($jsonb) AS incoming(#${types.mkString(", ")})
          ON CONFLICT #$target DO UPDATE SET #${updated.mkString(", ")}
          #${if overwrite then "" else "WHERE stored.position < excluded.position"}""".apply(json)

  private def table(readModel: Backend.ReadModel): String = PostgresBackend.table(config.schema, readModel)

  /** The table of the read model version `id`, declared or not. */
  private def table(id: ReadModel.Id): String = s"${quote(config.schema)}.${quote(Names.table(id.name, id.version))}"

  /** The view of `readModel`'s current version. */
  private def view(readModel: Backend.ReadModel): String =
    s"${quote(config.schema)}.${quote(Names.view(readModel))}"

  /** The condition under which a row of `readModel`, aliased `stored`, matches every filter of `lookup` that
    * `arguments` has one for, each with its own of the `jsonb` array `request.arguments`: always, if there is none.
    */
  private def matches(
      readModel: Backend.ReadModel,
      lookup: Backend.Lookup,
      arguments: List[Option[Json]]
  ): String =
    val conditions = lookup.filters
      .zip(arguments)
      .zipWithIndex
      .collect:
        case ((filter, Some(_)), index) => matches(readModel, filter, s"(request.arguments -> $index)")
    ("TRUE" :: conditions).mkString(" AND ")

  /** The condition under which a row of `readModel`, aliased `stored`, matches `filter` with the `jsonb` `argument`. */
  private def matches(readModel: Backend.ReadModel, filter: Backend.Part, argument: String): String =
    val (name, holds) = derived(readModel, filter.column)
    filter.kind match
      case io.taig.grimm.Lookup.Kind.Equal => compares(holds, s"stored.$name", "=", cast(holds, argument))
      case io.taig.grimm.Lookup.Kind.Range =>
        // `x >= v AND (inclusive OR x <> v)` rather than a `CASE`, so the index serves the comparison
        def bound(side: String, operator: String) =
          val value = cast(holds, s"($argument -> '$side' -> 'value')")
          s"(coalesce(jsonb_typeof($argument -> '$side'), 'null') = 'null' OR " +
            s"(${compares(holds, s"stored.$name", s"$operator=", value)} AND " +
            s"(($argument -> '$side' ->> 'inclusive')::boolean OR stored.$name <> $value)))"
        // Unbounded on both sides, a row without a value still matches nothing
        s"stored.$name IS NOT NULL AND ${bound("lower", ">")} AND ${bound("upper", "<")}"
      // The GIN index serves this
      case io.taig.grimm.Lookup.Kind.Contains => contains(holds, s"stored.$name", argument)
      // No index serves this. It looks each element of the row up in the argument, which takes about as long however
      // many the argument has. `NULL` has no elements, so a row without a value matches
      case io.taig.grimm.Lookup.Kind.ContainsNone =>
        s"NOT EXISTS (SELECT FROM jsonb_array_elements(stored.$name) held " +
          s"WHERE ${contains(holds, argument, "held.value")})"
      // The GIN index serves this, and nothing beyond what it holds counts
      case io.taig.grimm.Lookup.Kind.StartsWith => s"stored.$name @@ ($argument #>> '{}')::tsquery"
      case io.taig.grimm.Lookup.Kind.Near       =>
        // The GiST index serves the box around the center, the chord decides
        val box = s"cube_enlarge(${cast(Comparison.Holds.Point, s"($argument -> 'center')")}, " +
          s"($argument ->> 'margin')::float8, 3)"
        s"(stored.$name <@ $box AND ${chord(s"stored.$name", argument)} <= ($argument ->> 'within')::float8)"
      case io.taig.grimm.Lookup.Kind.Overlaps =>
        def bound(side: String) = s"($argument -> '$side' ->> 'value')::timestamptz"
        def inclusive(side: String, inclusive: String, exclusive: String) =
          s"(CASE WHEN ($argument -> '$side' ->> 'inclusive')::boolean THEN '$inclusive' ELSE '$exclusive' END)"
        s"stored.$name && tstzrange(${bound("lower")}, ${bound("upper")}, " +
          s"${inclusive("lower", "[", "(")} || ${inclusive("upper", "]", ")")})"
      case io.taig.grimm.Lookup.Kind.Due => compares(holds, s"stored.$name", "<=", cast(holds, argument))
      // An ordering is never among the filters
      case io.taig.grimm.Lookup.Kind.Ascending | io.taig.grimm.Lookup.Kind.Descending => "TRUE"

  private val rowOf: Decoder[Backend.Row] =
    (_text *: jsonb *: int8).map((key, state, position) => Backend.Row(key.flattenTo(List), state, Position(position)))

  /** The events as one `jsonb` array, inserted in order unless one of their ids is stored already or `condition`
    * selects a stored event. It returns each inserted id with its position, and each id stored already without one.
    *
    * If it inserts any, every node is told so once the transaction commits (ADR 0067).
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
          ),
          told AS (SELECT pg_notify($text, '') FROM inserted LIMIT 1)
          SELECT id, position FROM inserted, told UNION ALL SELECT id, NULL FROM duplicate"""
        .apply(NodeConnection.channel(config.schema))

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

object PostgresBackend:
  /** The first keys of the two-int advisory locks a store takes, each with `hashtext` of its schema as the second. All
    * of them are a transaction's, but for those of a node, which its session holds: that it builds, and, with
    * `hashtext` of what [[builder]] and [[inTenure]] say as the second key, for which application version it does,
    * which tenure it has a store open in, and that it runs the runners of that tenure.
    *
    * No later release may change what names a lock: nodes of two of them run beside each other during a deploy, and
    * only wait for each other if they ask for the same one.
    */
  private[postgres] object Lock:
    val Append: Int = 0x6772696d
    val Ddl: Int = 0x6772696e
    val Tenure: Int = 0x6772696f
    val Build: Int = 0x67726970
    val Occupancy: Int = 0x67726971
    val Builder: Int = 0x67726972
    val Runners: Int = 0x67726973

  /** What an entry of an index has room for: the bytes of its columns, besides its own header of up to 16, and how many
    * columns there are. A B-tree takes entries of up to 2704 bytes, and a GiST page of 8152 has to hold two, each with
    * its points or spans besides.
    */
  private object Room:
    val Btree: Int = 2704 - 16
    val Gist: Int = 8152 / 2 - 16 - 128

    /** How many columns Postgres lets an index have. */
    val Columns: Int = 32

  private val configure: skunk.Query[String, (String, String)] =
    sql"SELECT set_config('lock_timeout', $text, true), set_config('plan_cache_mode', 'force_custom_plan', true)"
      .query(text *: text)

  private[postgres] val lock: skunk.Query[(Int, String), Boolean] =
    sql"SELECT true FROM pg_advisory_xact_lock($int4, hashtext($text))".query(bool)

  /** Takes the same locks as [[lock]], each beside every other transaction that shares it. */
  private val shared: skunk.Query[(Int, String), Boolean] =
    sql"SELECT true FROM pg_advisory_xact_lock_shared($int4, hashtext($text))".query(bool)

  /** Takes the session's lock, and waits until it is free. */
  private val taken: skunk.Query[(Int, String), Boolean] =
    sql"SELECT true FROM pg_advisory_lock($int4, hashtext($text))".query(bool)

  /** Takes the session's lock beside every other session that shares it. */
  private val sharing: skunk.Query[(Int, String), Boolean] =
    sql"SELECT true FROM pg_advisory_lock_shared($int4, hashtext($text))".query(bool)

  /** Takes the lock if no session has it, until the transaction ends, and says whether it did. */
  private val tryAlone: skunk.Query[(Int, String), Boolean] =
    sql"SELECT pg_try_advisory_xact_lock($int4, hashtext($text))".query(bool)

  /** Shares the lock if no session has it alone, until the transaction ends, and says whether it did. */
  private val tryShared: skunk.Query[(Int, String), Boolean] =
    sql"SELECT pg_try_advisory_xact_lock_shared($int4, hashtext($text))".query(bool)

  /** What names the locks of the tenure numbered `tenure` in `schema`: the one that the nodes share which have a store
    * open in it, and the one of the node that runs its runners. No later release may change it, as for every [[Lock]].
    */
  private[postgres] def inTenure(schema: String, tenure: TenureNumber): String = s"$schema ${tenure.value}"

  /** The name that Postgres shows the session by that holds a lock alone. */
  private val holding: skunk.Query[(Int, String), String] =
    sql"""SELECT activity.application_name
          FROM pg_locks held JOIN pg_stat_activity activity ON activity.pid = held.pid
          WHERE held.locktype = 'advisory'
            AND held.database = (SELECT oid FROM pg_database WHERE datname = current_database())
            AND held.classid = $int4::oid
            AND held.objid = hashtext($text)::oid
            AND held.objsubid = 2
            AND held.mode = 'ExclusiveLock'
            AND held.granted""".query(text)

  /** What names the lock that the node has which builds the application version `version` in `schema`. No later release
    * may change it, as for every [[Lock]].
    */
  private[postgres] def builder(schema: String, version: Fingerprint): String = s"$schema ${version.value}"

  /** Whether the schema that the first argument names has the table that the second one names. It reads the catalog as
    * any table is read, so a transaction that waited for a lock finds what was committed meanwhile. `to_regclass`
    * answers from a cache that may be older than that.
    */
  private val exists: skunk.Query[(String, String), Boolean] =
    sql"""SELECT EXISTS (
            SELECT FROM pg_class JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace
            WHERE pg_namespace.nspname = $text AND pg_class.relname = $text
          )""".query(bool)

  /** How long a session waits before it asks for a lock again that it didn't get. */
  private val pause: skunk.Query[Void, Boolean] = sql"SELECT true FROM pg_sleep(0.1)".query(bool)

  /** `timeout` as the setting `lock_timeout` takes it, where none at all would mean to wait for good. */
  private def milliseconds(timeout: FiniteDuration): String = s"${timeout.toMillis.max(1)}ms"

  /** A lock that wasn't free within `timeout`, as Postgres's `lock_timeout` says, as a [[Defect.LockTimeout]]. */
  private def timedOut(timeout: FiniteDuration): PartialFunction[Throwable, Throwable] =
    case failure: StatementFailure if failure.code.contains(SqlState.LockNotAvailable.code) =>
      Defect.LockTimeout(timeout)

  /** A time, as the `timestamptz` that holds it to the microsecond. */
  private val instant: Encoder[Instant] = timestamptz.contramap(_.atOffset(ZoneOffset.UTC))

  /** How many rows there are and when the first of them is due. */
  private val backlogged: Decoder[Backlog.Rows] =
    (int8 *: timestamptz).map((count, first) => Backlog.Rows(count, first.toInstant))

  /** How many rows are due and when the first of them is, and how many are due later and when the first of those is. */
  private val backlog: Decoder[Backlog] =
    (int8 *: timestamptz.opt *: int8 *: timestamptz.opt).map: (due, firstDue, later, firstLater) =>
      Backlog(
        firstDue.map(first => Backlog.Rows(due, first.toInstant)),
        firstLater.map(first => Backlog.Rows(later, first.toInstant))
      )

  /** A read model version's identity, as the `name` and `version` columns of `read_model`. */
  private val versionId: Codec[ReadModel.Id] =
    (text *: int4).imap((name, version) => ReadModel.Id(name, version))(id => (id.name, id.version))

  /** A row of `read_model`. */
  private val version: Decoder[Backend.Version] =
    (versionId *: text *: bool *: bool).map: (id, fingerprint, current, maintained) =>
      Backend.Version(id, Fingerprint.stored(fingerprint), current, maintained)

  /** A row of `event_type`, and whether there is an event of it. */
  private val eventType: Decoder[Backend.EventType] =
    (text *: jsonb[Tagging] *: bool).map((name, tagging, holds) => Backend.EventType(name, tagging, holds))

  /** The row of `tenure`. */
  private val tenure: Decoder[Backend.Tenure] =
    (int8 *: text).map((number, version) => Backend.Tenure(TenureNumber(number), Fingerprint.stored(version)))

  /** A runner's identity, as the `kind`, `name` and `version` columns of the registry: a read model version by its read
    * model's name and its version, the erasure runner by the fingerprint of what it erases, and an automation by its
    * name, as is a job, all with version 0.
    */
  private val runner: Encoder[RunnerId] = (text *: text *: int4).contramap:
    case RunnerId.ReadModel(id)    => ("read_model", id.name, id.version)
    case RunnerId.Erasure(erasing) => ("erasure", erasing.value, 0)
    case RunnerId.Automation(name) => ("automation", name, 0)
    case RunnerId.Job(name)        => ("job", name, 0)

  /** The columns of the registry that [[registration]] writes, and that [[registered]] reads after the runner's. */
  private val registrationColumns: String =
    "position, failed_since, failed_position, failure, resumed, paused_since, paused_until, refusals, paused_for"

  /** A registration, as the [[registrationColumns]] of the registry. */
  private val registration: Encoder[Backend.Registration] =
    (int8 *: instant.opt *: int8.opt *: text.opt *: bool.opt *: instant.opt *: instant.opt *: int4.opt *: interval)
      .contramap: registration =>
        (
          registration.checkpoint.value,
          registration.failure.map(_.since),
          registration.failure.map(_.position.value),
          registration.failure.map(_.exception),
          registration.failure.map(_.resumed),
          registration.pause.map(_.since),
          registration.pause.map(_.until),
          registration.pause.map(_.refusals),
          registration.pausedFor
        )

  /** A row of the registry: the runner it registers, and its registration. */
  private val registered: Decoder[(RunnerId, Backend.Registration)] =
    (text *: text *: int4 *: int8 *: timestamptz.opt *: int8.opt *: text.opt *: bool.opt *: timestamptz.opt *: timestamptz.opt *: int4.opt *: interval)
      .emap:
        (
            kind,
            name,
            version,
            position,
            failedSince,
            failedAt,
            failure,
            resumed,
            pausedSince,
            pausedUntil,
            refusals,
            pausedFor
        ) =>
          val id = kind match
            case "read_model" => Right(RunnerId.ReadModel(ReadModel.Id(name, version)))
            case "erasure"    => Right(RunnerId.Erasure(Fingerprint.stored(name)))
            case "automation" => Right(RunnerId.Automation(name))
            case "job"        => Right(RunnerId.Job(name))
            case _            => Left(s"No runner is of the kind $kind")
          id.map: id =>
            id -> Backend.Registration(
              Position(position),
              (failedSince, failedAt, failure, resumed).mapN: (since, at, exception, resumed) =>
                Backend.Failure(since.toInstant, Position(at), exception, resumed),
              (pausedSince, pausedUntil, refusals).mapN: (since, until, refusals) =>
                Backend.Pause(since.toInstant, until.toInstant, refusals),
              pausedFor
            )

  /** A moment, as the column of the time that it was at, and the one beside it of how long the runner had paused. */
  private val moment: Codec[Backend.Moment] =
    (timestamptz *: interval).imap((at, paused) => Backend.Moment(at.toInstant, paused))(moment =>
      (moment.at.atOffset(ZoneOffset.UTC), moment.paused)
    )

  /** The key of an entry, as its `key` column: an event by its position, and a row by the texts of its key. */
  private val entryKey: Encoder[Backend.Entry.Key] = jsonb.contramap:
    case Backend.Entry.Key.Event(position) => Json.fromLong(position.value)
    case Backend.Entry.Key.Row(key)        => Json.fromValues(key.map(Json.fromString))

  /** What an entry is of, as its `key` and `position` columns: the position is there for a row alone. */
  private val entryTaken: Decoder[Backend.Entry.Taken] = (jsonb *: int8.opt).emap:
    case (key, None)           => key.as[Long].bimap(_.getMessage, at => Backend.Entry.Taken.Event(Position(at)))
    case (key, Some(position)) =>
      key.as[List[String]].bimap(_.getMessage, Backend.Entry.Taken.Row(_, Position(position)))

  /** The `position` column of an entry of what was `taken`. An event has its position as its key already. */
  private def rowPosition(taken: Backend.Entry.Taken): Option[Long] = taken match
    case Backend.Entry.Taken.Event(_)         => None
    case Backend.Entry.Taken.Row(_, position) => Some(position.value)

  /** The columns of `entry` that [[entryState]] writes, and that [[entry]] reads after the key. */
  private val entryStateColumns: String =
    "position, tried, tried_paused, due, failures, failure, node, started, started_paused"

  /** What an entry says of its key, as the [[entryStateColumns]] of `entry`. */
  private val entryState: Encoder[Backend.Entry] =
    (int8.opt *: moment.opt *: instant *: int4 *: text.opt *: uuid.opt *: moment.opt).contramap: entry =>
      (
        rowPosition(entry.taken),
        entry.failure.map(_.since),
        entry.due,
        entry.failure.fold(0)(_.times),
        entry.failure.map(_.exception),
        entry.start.map(_.node),
        entry.start.map(_.at)
      )

  /** The columns of `entry`, aliased so, that [[entry]] reads. */
  private val entryColumns: String =
    s"key, $entryStateColumns".split(", ").map("entry." + _).mkString(", ")

  /** A row of `entry`, but for the runner it is of. */
  private val entry: Decoder[Backend.Entry] =
    (entryTaken *: moment.opt *: timestamptz *: int4 *: text.opt *: uuid.opt *: moment.opt).map:
      (taken, tried, due, failures, exception, node, started) =>
        Backend.Entry(
          taken,
          due.toInstant,
          (tried, exception).mapN((tried, exception) => Backend.Entry.Failure(tried, failures, exception)),
          (node, started).mapN(Backend.Entry.Start(_, _))
        )

  /** Whether a row of `entry` is of something that failed and that nothing tries, as [[Backend.Entry.waits]] says. */
  private val waits: String = "(failures > 0 AND node IS NULL)"

  /** The query for those rows of `entered` that failed most, of those that failed and wait and meet the `condition`: as
    * many as it is given, and of those that failed as often, those due first.
    */
  private def most(condition: String): Fragment[Int] =
    sql"SELECT * FROM entered WHERE #$waits AND #$condition ORDER BY failures DESC, due LIMIT $int4"

  /** What depends on the table or view the first argument names, or on its row type, other than the view itself and the
    * one the second argument names: views by their names, anything else, such as a function returning its rows, as
    * Postgres describes it. Nothing if there is no such relation.
    */
  private val dependents: skunk.Query[(String, String), String] =
    sql"""WITH target AS (SELECT oid, reltype FROM pg_class WHERE oid = to_regclass($text))
          SELECT DISTINCT coalesce(rewrite.ev_class::regclass::text, pg_describe_object(dependency.classid, dependency.objid, dependency.objsubid))
          FROM target
          JOIN pg_depend dependency ON dependency.deptype = 'n' AND (
            (dependency.refclassid = 'pg_class'::regclass AND dependency.refobjid = target.oid) OR
            (dependency.refclassid = 'pg_type'::regclass AND dependency.refobjid = target.reltype)
          )
          LEFT JOIN pg_rewrite rewrite ON dependency.classid = 'pg_rewrite'::regclass AND rewrite.oid = dependency.objid
          WHERE rewrite.ev_class IS DISTINCT FROM target.oid
            AND (rewrite.ev_class IS NULL OR rewrite.ev_class IS DISTINCT FROM to_regclass($text))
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
  private def derived(readModel: Backend.ReadModel, path: List[String]): (String, Comparison.Holds) =
    (quote(column(path)), readModel.columns.find(_.path == path).fold(Comparison.Holds.Document)(_.holds))

  /** The SQL type of a derived column that holds `holds`: text in the `C` collation, so it compares code points, a
    * date-time as a `timestamptz`, which holds its canonical text's six fraction digits exactly, a point as the `cube`
    * of its unit vector, whose coordinates are the `float8`s the store computed, a span as a `tstzrange`, and the
    * beginnings of texts as a `tsvector`, each a lexeme of its own.
    */
  private def columnType(holds: Comparison.Holds): String = holds match
    case Comparison.Holds.Text                                    => "text COLLATE \"C\""
    case Comparison.Holds.Number                                  => "numeric"
    case Comparison.Holds.Boolean                                 => "boolean"
    case Comparison.Holds.Instant                                 => "timestamptz"
    case Comparison.Holds.Point                                   => "cube"
    case Comparison.Holds.Span                                    => "tstzrange"
    case Comparison.Holds.Beginnings                              => "tsvector"
    case Comparison.Holds.PlainValues | Comparison.Holds.Document => "jsonb"

  /** The `jsonb` expression `json` as a value of a derived column that holds `holds`, or `NULL` if it is. A date-time's
    * canonical text names its offset, so it reads the same whatever the session's time zone. A point's coordinates,
    * written as the shortest decimals that name them, are read back as exactly the same `float8`s.
    */
  private def cast(holds: Comparison.Holds, json: String): String = holds match
    case Comparison.Holds.Text    => s"($json #>> '{}')"
    case Comparison.Holds.Number  => s"($json)::numeric"
    case Comparison.Holds.Boolean => s"($json)::boolean"
    case Comparison.Holds.Instant => s"($json #>> '{}')::timestamptz"
    case Comparison.Holds.Point   => s"(translate(($json)::text, '[]', '()'))::cube"
    // Without bounds, a range is unbounded rather than `NULL`
    case Comparison.Holds.Span =>
      s"(CASE WHEN $json IS NULL THEN NULL " +
        s"ELSE tstzrange(($json ->> 'start')::timestamptz, ($json ->> 'end')::timestamptz, '[)') END)"
    // The texts as they are, without a parser, a dictionary or a configuration, which would know a language
    case Comparison.Holds.Beginnings =>
      s"(CASE WHEN $json IS NULL THEN NULL " +
        s"ELSE array_to_tsvector(ARRAY(SELECT jsonb_array_elements_text($json))) END)"
    case Comparison.Holds.PlainValues | Comparison.Holds.Document => json

  /** The highest value of the derived column `column`, which holds the scalar `holds`, among the rows of a group, as
    * the `jsonb` a backend compares, or `NULL` if none of them has one. Text compares in the collation of its column.
    */
  private def highest(holds: Comparison.Holds, column: String): String = holds match
    case Comparison.Holds.Boolean => s"to_jsonb(bool_or($column))"
    case Comparison.Holds.Instant =>
      s"to_jsonb(to_char(max($column) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))"
    // A store refuses to look for the highest of anything that isn't a scalar
    case Comparison.Holds.Text | Comparison.Holds.Number | Comparison.Holds.Point | Comparison.Holds.Span |
        Comparison.Holds.Beginnings | Comparison.Holds.PlainValues | Comparison.Holds.Document =>
      s"to_jsonb(max($column))"

  /** The `argument` of `filter` as a statement's parameter holds it, for the filter's condition to read: as the store
    * gives it, but for the beginnings of texts, which are the text of a [[tsquery]].
    */
  private def parameter(filter: Backend.Part, argument: Json): Json = filter.kind match
    case io.taig.grimm.Lookup.Kind.StartsWith => Json.fromString(tsquery(Comparison.texts(argument)))
    case _                                    => argument

  /** The text of a `tsquery` that a `tsvector` matches if each of `beginnings` begins one of its lexemes. A quoted text
    * stands for itself, whatever it holds, once its quotes and backslashes are doubled. They are joined as a balanced
    * tree, as Postgres goes one level deeper into its stack per level of operators, and a chain of tens of thousands
    * exceeds that (ADR 0052).
    */
  private def tsquery(beginnings: Vector[String]): String =
    if beginnings.sizeIs > 1 then
      val (left, right) = beginnings.splitAt(beginnings.size / 2)
      s"(${tsquery(left)} & ${tsquery(right)})"
    else beginnings.map(text => s"'${text.replace("\\", "\\\\").replace("'", "''")}':*").mkString

  /** What an index holds of `value`, a value of a derived column that holds `holds`: the first characters of a text and
    * the hash of `jsonb`, so that it fits an entry whatever its length, and anything else as it is (ADR 0039).
    */
  private def indexed(holds: Comparison.Holds, value: String): String = holds match
    case Comparison.Holds.Text                                    => s"left($value, ${Limits.characters})"
    case Comparison.Holds.PlainValues | Comparison.Holds.Document => s"jsonb_hash_extended($value, 0)"
    case _                                                        => value

  /** Whether the derived column `column`, which holds `holds`, compares as `operator`, one of `=`, `>=` and `<=`, with
    * `value`. If an index holds less than the whole of either, what it holds of both is compared first, which narrows
    * the rows down through the index: it compares alike wherever the whole does.
    */
  private def compares(holds: Comparison.Holds, column: String, operator: String, value: String): String =
    val whole = s"$column $operator $value"
    if indexed(holds, column) == column then whole
    else s"(${indexed(holds, column)} $operator ${indexed(holds, value)} AND $whole)"

  /** The condition that the `jsonb` array `elements`, a value of a derived column that holds `holds` or an argument of
    * the same schema, has an element equal to `element`. A GIN index over `elements` serves it.
    */
  private def contains(holds: Comparison.Holds, elements: String, element: String): String =
    val containment = s"$elements @> jsonb_build_array($element)"
    holds match
      case Comparison.Holds.PlainValues => containment
      // It also holds for an element that merely contains the one looked for, as an object or an array may. An
      // unqualified `element` would be the column of that name that a read model derives, if it does
      case _ =>
        s"($containment AND " +
          s"EXISTS (SELECT FROM jsonb_array_elements($elements) element WHERE element.value = $element))"

  /** The bytes a value of a column that holds `holds` takes at most in an entry of an index, aligned and with the
    * header of one whose length varies.
    */
  private def width(holds: Comparison.Holds): Int = holds match
    case Comparison.Holds.Text | Comparison.Holds.Number => Limits.bytes + 8
    case _                                               => 8

  /** The first of `columns`, each with the bytes it takes at most, that fit `room` bytes together and that one index
    * takes: an index over them holds every row, however long its values are, and only narrows the rows down, or gives
    * the first part of their order, so the rest needn't be in it.
    */
  private def fitting(room: Int)(columns: List[(String, Int)]): List[String] =
    val sizes = columns.map(_._2).scanLeft(0)(_ + _).drop(1)
    columns.zip(sizes).takeWhile(_._2 <= room).take(Room.Columns).map(_._1._1)

  /** The square of the chord between the `cube` `point` and the center of the `jsonb` circle `circle`, `[x, y, z]`
    * under `center`, computed exactly as [[io.taig.grimm.Sphere.chord]] computes it: three differences, three squares
    * and two sums, from the left, each its own `float8` operator, so no two of them are ever fused.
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

  /** The direction that `ordering` orders in. */
  private def direction(ordering: Backend.Part): Direction =
    if ordering.kind == io.taig.grimm.Lookup.Kind.Descending then Direction.Descending else Direction.Ascending

  /** The direction that the keys of `lookup`'s rows are ordered in: its last ordering's, or ascending without one. */
  private def directionOfKeys(lookup: Backend.Lookup): Direction =
    lookup.orderings.lastOption.fold(Direction.Ascending)(direction)

  /** The direction rows are ordered in, as an `ORDER BY` and an index name it, and the `operator` that holds between a
    * value and one that comes before it.
    */
  private enum Direction(val sql: String, val operator: String):
    case Ascending extends Direction("ASC", ">")
    case Descending extends Direction("DESC", "<")

  /** The `arguments` of `lookup` as the one `jsonb` array its statement takes: each at its filter's index, as the
    * filter's condition reads it, and `null` for a filter that is left out before another one, whose element the
    * statement never reads. It ends with the last filter that isn't left out, so that a lookup with many filters
    * doesn't send a `null` for each of them.
    */
  private def encoded(lookup: Backend.Lookup, arguments: List[Option[Json]]): Json =
    Json.fromValues:
      lookup.filters
        .zip(arguments)
        .take(arguments.lastIndexWhere(_.isDefined) + 1)
        .map((filter, argument) => argument.fold(Json.Null)(parameter(filter, _)))

  /** What a row of `readModel`, aliased `stored`, is ordered by for `lookup`'s `ordering`: its column, or the chord
    * between its point and the circle a nearness ordering takes as its argument.
    */
  private def orderedBy(readModel: Backend.ReadModel, lookup: Backend.Lookup, ordering: Backend.Part): String =
    val column = s"stored.${derived(readModel, ordering.column)._1}"
    lookup.measuredFrom(ordering).fold(column)(index => chord(column, s"(request.arguments -> $index)"))

  /** The order of `readModel`'s rows, aliased `stored`, for `lookup`'s orderings: what each orders by, nulls last, in
    * its direction, then the keys in the direction of the last one. Without an ordering, the keys ascending. A text is
    * ordered by what an index holds of it before the whole of it, which is the same order, so Postgres reads the rows
    * in the index's order and only sorts those that agree in what it holds.
    */
  private def order(readModel: Backend.ReadModel, lookup: Backend.Lookup): List[String] =
    val orderings = lookup.orderings.flatMap: ordering =>
      val whole = orderedBy(readModel, lookup, ordering)
      List(indexed(derived(readModel, ordering.column)._2, whole), whole).distinct
        .map(by => s"$by ${direction(ordering).sql} NULLS LAST")
    val ofKeys = directionOfKeys(lookup)
    orderings ++ readModel.keys.map(key => s"stored.${quote(snake(key))} COLLATE \"C\" ${ofKeys.sql}")

  /** The `ORDER BY` of `readModel`'s rows, aliased `stored`, in `lookup`'s [[order]]. A global read model's one row has
    * nothing to order by.
    */
  private def ordered(readModel: Backend.ReadModel, lookup: Backend.Lookup): String =
    val by = order(readModel, lookup)
    if by.isEmpty then "" else by.mkString("ORDER BY ", ", ", "")

  /** The condition under which a row of `readModel`, aliased `stored`, comes past `after` in `lookup`'s order, with the
    * cursor as the `jsonb` `request.seek`: it comes past the cursor's value in an ordering, where no value comes past
    * every other, or ties with it there and comes past it in what decides next, which is the keys after the last
    * ordering. A nearness ordering's cursor is a point, `[x, y, z]`, whose chord from the center the row's is compared
    * with.
    */
  private def seek(readModel: Backend.ReadModel, lookup: Backend.Lookup, after: Backend.After): String =
    val keys =
      if readModel.keys.isEmpty then "FALSE"
      else
        val columns = readModel.keys.map(key => s"stored.${quote(snake(key))} COLLATE \"C\"")
        val values = readModel.keys.indices.map(index => s"(request.seek -> 'key' ->> $index)")
        val operator = directionOfKeys(lookup).operator
        s"(${columns.mkString(", ")}) $operator (${values.mkString(", ")})"
    lookup.orderings
      .zip(after.orderings)
      .zipWithIndex
      .foldRight(keys):
        case (((ordering, None), _), next) =>
          s"(stored.${derived(readModel, ordering.column)._1} IS NULL AND $next)"
        case (((ordering, Some(_)), position), next) =>
          val (name, holds) = derived(readModel, ordering.column)
          val sought = s"(request.seek -> 'orderings' -> $position)"
          val by = orderedBy(readModel, lookup, ordering)
          val value = lookup
            .measuredFrom(ordering)
            .fold(cast(holds, sought)): index =>
              chord(coordinate => s"($sought ->> $coordinate)::float8", s"(request.arguments -> $index)")
          s"($by ${direction(ordering).operator} $value OR ($by = $value AND $next) OR stored.$name IS NULL)"

  /** The index method that serves `part`, if any does. */
  private def method(part: Backend.Part): Option[Names.Method] = Names.Method(part.kind)

  /** The columns of `lookup`'s index of `method`, a GIN or a GiST: its scalar equality columns, as an index holds them,
    * then the columns of the parts the method serves. An equality column of `jsonb` has no operator class for `=` in
    * either, so it is left out, and so are those of a GiST that don't fit. A GIN has an entry for each value.
    */
  private def joined(readModel: Backend.ReadModel, lookup: Backend.Lookup, method: Names.Method): List[String] =
    val scalars = lookup.filters
      .filter(_.kind == io.taig.grimm.Lookup.Kind.Equal)
      .map(filter => derived(readModel, filter.column))
      .collect { case (name, holds) if holds.scalar => (indexed(holds, name), width(holds)) }
      .distinct
    val equal = method match
      // An entry of an inner page holds the least and the greatest value of each column
      case Names.Method.Gist => fitting(Room.Gist)(scalars.map((column, width) => (column, 2 * width)))
      case _                 => scalars.map(_._1)
    val served = lookup.parts.filter(this.method(_).contains(method)).map(part => derived(readModel, part.column)._1)
    (equal ++ served).distinct

  /** The `CREATE EXTENSION` statements of every extension `readModels` need: `btree_gin` or `btree_gist` if a GIN or a
    * GiST index joins equality columns, and `cube` for points.
    */
  private[postgres] def extensions(readModels: List[Backend.ReadModel]): List[String] =
    def joins(method: Names.Method) = readModels.exists: readModel =>
      readModel.lookups.exists: lookup =>
        val served = lookup.parts.filter(this.method(_).contains(method)).map(_.column).distinct
        served.nonEmpty && joined(readModel, lookup, method).sizeIs > served.size
    val points = readModels.exists(_.columns.exists(_.holds == Comparison.Holds.Point))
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

  /** How a store opens the schema `config` names: over a [[PostgresKeyStore]] on a pool of its own, and as a backend.
    */
  def factory[F[_]](config: PostgresConfig)(using Async[F]): Backend.Factory[F] = factory(config, Migrations.all)

  /** How a store opens the schema `config` names, as a release of Grimm does whose tables are made by `migrations`. */
  private[postgres] def factory[F[_]](config: PostgresConfig, migrations: List[Migrations.Migration])(using
      Async[F]
  ): Backend.Factory[F] = Backend.Factory(PostgresKeyStore(config), PostgresBackend(config, _, migrations))

  /** A backend on its own pool of `config.poolSize` connections, keeping the rows of `readModels`. If its schema has no
    * tables yet, it creates them first, and otherwise it leaves them as they are, even if they are
    * [[Backend.outdated]]. Refuses a database that lacks an extension the read models need, before it creates anything,
    * and a schema that a newer release migrated.
    */
  def apply[F[_]](config: PostgresConfig, readModels: List[Backend.ReadModel])(using
      Async[F]
  ): Resource[F, Backend[F]] = PostgresBackend(config, readModels, Migrations.all)

  private def apply[F[_]](
      config: PostgresConfig,
      readModels: List[Backend.ReadModel],
      migrations: List[Migrations.Migration]
  )(using Async[F]): Resource[F, Backend[F]] =
    pool(config, config.poolSize)
      .evalTap(_.use(missing(_, readModels)))
      .evalTap(_.use(create(_, config.schema, migrations)))
      .map(new PostgresBackend(_, config, readModels, migrations))

  /** Raises [[Defect.MissingExtensions]] with a statement per extension `readModels` need that the database lacks. */
  private def missing[F[_]](session: Session[F], readModels: List[Backend.ReadModel])(using F: Async[F]): F[Unit] =
    val needed = extensions(readModels)
    session
      .execute(sql"SELECT extname::text FROM pg_extension WHERE extname = ANY(${_text})".query(text))(Arr(needed*))
      .flatMap: installed =>
        NonEmptyList
          .fromList(needed.filterNot(installed.contains).map(name => s"CREATE EXTENSION IF NOT EXISTS $name;"))
          .traverse_(statements => F.raiseError(Defect.MissingExtensions(statements)))

  /** A pool of up to `size` sessions that plan every statement for its arguments, and whose transactions read what was
    * committed before each statement. It is the only way a store connects, so whatever a statement fails with is a
    * [[StatementFailure]], which shows none of its values, and every connection is one that has [[Probes]]. Refuses, as
    * a [[Defect.UnnameableSchema]], a schema whose name is empty or longer than Postgres keeps whole: it would truncate
    * it, so two such names would share a schema, but not the advisory locks taken on their whole names.
    *
    * It [[closing closes]] once every session came back. One may still wait for the answer to a statement although
    * whoever sent it was canceled, as a statement can't be (ADR 0070).
    */
  private[postgres] def pool[F[_]](config: PostgresConfig, size: Int)(using
      F: Async[F]
  ): Resource[F, Resource[F, Session[F]]] =
    // Skunk's spans record the exceptions it raises before they are concealed, values and all
    given TracerProvider[F] = TracerProvider.noop[F]
    given MeterProvider[F] = MeterProvider.noop[F]
    given Console[F] = silent[F]
    given Network[F] = Network.forAsync[F]
    if config.schema.isEmpty || Names.long(config.schema) then
      Resource.raiseError(Defect.UnnameableSchema(config.schema): Throwable)
    else
      Resource
        .eval(Probes.options[F])
        .flatMap: options =>
          closing:
            Session
              .Builder[F]
              .withHost(config.host)
              .withPort(config.port)
              .withUserAndPassword(config.user, config.password)
              .withDatabase(config.database)
              .withSocketOptions(Session.DefaultSocketOptions ++ options)
              .withConnectionParameters(
                // A statement that waited for a lock has to see what was committed meanwhile, whatever the database's
                // default
                Session.DefaultConnectionParameters ++ Probes.parameters ++
                  Map("plan_cache_mode" -> "force_custom_plan", "default_transaction_isolation" -> "read committed")
              )
              .pooled(size)
        .map(_.map(_.mapK(StatementFailure.concealing[F])))

  /** `pool`, which closes once everything it gave out came back, and gives out nothing from then on. Skunk's own fails
    * to close if a session isn't back, and then leaves every other one open. It opens new ones afterwards, which nobody
    * closes.
    */
  private def closing[F[_], A](pool: Resource[F, Resource[F, A]])(using F: Async[F]): Resource[F, Resource[F, A]] =
    // How many are out, or none once it is closed
    def close(out: SignallingRef[F, Option[Long]]): F[Unit] =
      out.waitUntil(_.contains(0)) *> out
        .modify:
          case Some(0) => (None, true)
          case others  => (others, false)
        .flatMap(close(out).unlessA(_))
    for
      sessions <- pool
      out <- Resource.make(SignallingRef.of[F, Option[Long]](Some(0)))(close)
      give = out.modify:
        case Some(count) => (Some(count + 1), true)
        case None        => (None, false)
    yield Resource.make(give.flatMap(F.raiseUnless(_)(IllegalStateException("The pool is closed"))))(_ =>
      out.update(_.map(_ - 1))
    ) *> sessions

  /** A console that prints nothing, for skunk's debug output: Grimm never logs (ADR 0009). */
  private def silent[F[_]](using F: Async[F]): Console[F] = new Console[F]:
    override def readLineWithCharset(charset: Charset): F[String] = F.pure("")
    override def print[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def println[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def error[A](value: A)(using Show[A]): F[Unit] = F.unit
    override def errorln[A](value: A)(using Show[A]): F[Unit] = F.unit

  /** The table that says which internal version the tables of the schema `name` are at. */
  private def meta(name: String): String = s"${quote(name)}.meta"

  /** The internal version that the tables of the schema `name` are at, or none if it has none yet. Refuses a schema
    * that a newer release migrated, which this one, that only knows versions up to `latest`, can't use.
    */
  private def stored[F[_]](session: Session[F], name: String, latest: Int)(using F: Async[F]): F[Option[Int]] =
    session
      .unique(exists)((name, "meta"))
      .ifM(session.option(sql"SELECT version FROM #${meta(name)}".query(int4)), F.pure(None))
      .flatTap(_.filter(_ > latest).traverse_(newer => F.raiseError(Defect.UnknownSchemaVersion(newer, latest))))

  /** Creates the schema `name` with the tables that `migrations` make, unless it has some, whichever release made them.
    * No version of the application holds a store there yet, so none is held up. It is done under the DDL lock, so of
    * stores that start together on one schema, one creates it.
    */
  private def create[F[_]](session: Session[F], name: String, migrations: List[Migrations.Migration])(using
      F: Async[F]
  ): F[Unit] =
    val creating = session.transaction.use: _ =>
      session.unique(lock)((Lock.Ddl, name)) *>
        stored(session, name, migrations.size).flatMap: version =>
          val tables =
            for
              _ <- session.execute(sql"CREATE SCHEMA IF NOT EXISTS #${quote(name)}".command)
              // No later release may change this table: an older one reads it to refuse a schema it doesn't know
              _ <- session.execute(sql"""CREATE TABLE #${meta(name)} (
                                           singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                                           version integer NOT NULL
                                         )""".command)
              _ <- migrating(session, name, migrations, from = 0)
            yield ()
          tables.whenA(version.isEmpty)
    stored(session, name, migrations.size).flatMap(version => creating.whenA(version.isEmpty))

  /** Runs those of `migrations` that the tables of the schema `name` lack, which are at the internal version `from`,
    * and records that they are at the latest one then.
    */
  private def migrating[F[_]](
      session: Session[F],
      name: String,
      migrations: List[Migrations.Migration],
      from: Int
  )(using F: Async[F]): F[Unit] =
    migrations
      .drop(from)
      .flatten
      .traverse_(statement => session.execute(sql"#${statement(quote(name))}".command)) *>
      session
        .execute(
          sql"""INSERT INTO #${meta(name)} (version) VALUES ($int4)
                ON CONFLICT (singleton) DO UPDATE SET version = excluded.version""".command
        )(migrations.size)
        .void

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
    *   - a B-tree over its equality columns, its range columns, the columns of its scalar orderings, each in its
    *     direction with nulls last, but for those that equality or an ordering before leaves nothing to decide, and
    *     then the key columns in the `C` collation its rows are ordered in, in the direction of the last ordering: as
    *     many of them as fit an entry, each as an index holds it. When rows are due is the last ordering. One that
    *     counts its rows orders none, so it does without the key columns
    *   - a GIN over its scalar equality columns, through `btree_gin`, and its membership and beginnings columns
    *   - a GiST over its scalar equality columns, through `btree_gist`, and its nearness and overlap columns
    *
    * There is none over what a lookup counts its rows by, or finds the highest value of: it reads every row that
    * matches either way.
    */
  private def indexes(schema: String, readModel: Backend.ReadModel): List[String] =
    val table = PostgresBackend.table(schema, readModel)
    readModel.lookups.flatMap: lookup =>
      val names = Names.indexes(readModel, lookup)
      val (equal, others) =
        // What orders the rows as well, as when they are due does, has its place among the orderings
        lookup.filters
          .filterNot(lookup.orderings.contains)
          .filter(method(_).contains(Names.Method.Btree))
          .partition(_.kind == io.taig.grimm.Lookup.Kind.Equal)
      def held(part: Backend.Part): (String, Int) =
        val (name, holds) = derived(readModel, part.column)
        (indexed(holds, name), width(holds))
      // Rows that agree in a column, by equality or an ordering before, tie in every other ordering over it
      val orderings = lookup.orderings
        .filter(method(_).contains(Names.Method.Btree))
        .distinctBy(_.column)
        .filterNot(ordering => equal.exists(_.column == ordering.column))
        .map: ordering =>
          val (column, width) = held(ordering)
          (s"$column ${direction(ordering).sql} NULLS LAST", width)
      val ofKeys = directionOfKeys(lookup)
      // Rows that are only counted come in no order
      val keys = if lookup.counting.isDefined then Nil
      else
        readModel.keys.map: key =>
          (s"${quote(snake(key))} COLLATE \"C\" ${ofKeys.sql}", width(Comparison.Holds.Text))
      val btree = fitting(Room.Btree)((equal ++ others).map(held).distinct ++ orderings ++ keys).mkString(", ")
      def using(name: Option[String], method: Names.Method) = name.map: name =>
        val columns = joined(readModel, lookup, method).mkString(", ")
        s"CREATE INDEX IF NOT EXISTS ${quote(name)} ON $table USING ${method.toString.toLowerCase} ($columns)"
      names.btree.map(name => s"CREATE INDEX IF NOT EXISTS ${quote(name)} ON $table ($btree)").toList ++
        using(names.gin, Names.Method.Gin) ++ using(names.gist, Names.Method.Gist)
