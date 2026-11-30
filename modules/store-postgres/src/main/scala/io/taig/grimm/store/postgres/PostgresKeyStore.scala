package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.Resource
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Tag
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import skunk.*
import skunk.circe.codec.all.*
import skunk.codec.all.*
import skunk.data.Arr
import skunk.implicits.*

import java.util.Base64

/** The key store that keeps each subject's key in `grimm_key` of the store's schema, a tombstone being a subject
  * without a key, destroyed at some time. It runs on a small pool of its own, and only plain statements, none of which
  * ever waits on the store-wide advisory lock: an append that holds the lock, on a connection of the store's pool, can
  * always fetch its keys, even with every other connection queued behind it (ADR 0005).
  *
  * Keys are drawn by Grimm and inserted, never computed by the database, which would need an extension.
  */
final private class PostgresKeyStore[F[_]] private (
    sessions: Resource[F, Session[F]],
    config: PostgresConfig,
    random: SecureRandom[F]
)(using F: Async[F])
    extends KeyStore[F]:
  private val table: String = s"${PostgresBackend.quote(config.schema)}.grimm_key"

  /** Inserts a new key for each subject that has none, then reads every subject's, in two statements: the second sees
    * the key of a create-or-get that raced the first and won.
    */
  override def createOrGet(subjects: Set[Tag]): F[Map[Tag, Key]] =
    NonEmptyList
      .fromList(subjects.toList)
      .fold(F.pure(Map.empty[Tag, Key])): subjects =>
        for
          fresh <- subjects.traverse(subject => Key.generate(random).tupleLeft(subject))
          rows = Json.fromValues(fresh.toList.map: (subject, key) =>
            Json.obj(
              "subject" -> Json.fromString(subject.show),
              "key" -> Json.fromString(Base64.getEncoder.encodeToString(key.toArray))
            ))
          found <- sessions.use: session =>
            session.execute(
              sql"""INSERT INTO #$table (subject, key)
                  SELECT k.subject, decode(k.key, 'base64') FROM jsonb_to_recordset($jsonb) AS k(subject text, key text)
                  ON CONFLICT (subject) DO NOTHING""".command
            )(rows) *> select(session, subjects)
          keys <- found.toList.traverse:
            case (subject, Some(key)) => F.pure(subject -> key)
            case (subject, None)      => F.raiseError(Defect.Erased(subject))
        yield keys.toMap

  override def get(subjects: Set[Tag]): F[Map[Tag, KeyStore.Entry]] =
    NonEmptyList
      .fromList(subjects.toList)
      .fold(F.pure(Map.empty[Tag, KeyStore.Entry])): subjects =>
        sessions
          .use(select(_, subjects))
          .flatMap: found =>
            subjects.toList
              .traverse: subject =>
                found
                  .get(subject)
                  .map(_.fold(KeyStore.Entry.Tombstone)(KeyStore.Entry.Present(_)))
                  .liftTo[F](Defect.MissingKey(subject))
                  .tupleLeft(subject)
              .map(_.toMap)

  override def destroy(subject: Tag): F[Unit] =
    sessions
      .use(
        _.execute(
          sql"""INSERT INTO #$table (subject, key, destroyed_at) VALUES ($text, NULL, now())
                ON CONFLICT (subject) DO UPDATE
                SET key = NULL, destroyed_at = coalesce(#$table.destroyed_at, excluded.destroyed_at)""".command
        )(subject.show)
      )
      .void

  /** The stored key of each of `subjects` that the table holds, `None` for a tombstone. */
  private def select(session: Session[F], subjects: NonEmptyList[Tag]): F[Map[Tag, Option[Key]]] =
    session
      .execute(sql"SELECT subject, key FROM #$table WHERE subject = ANY($_text)".query(text *: bytea.opt))(
        Arr(subjects.toList.map(_.show)*)
      )
      .flatMap:
        _.traverse: (subject, bytes) =>
          bytes
            .traverse(bytes => Key.stored(bytes).liftTo[F](IllegalStateException(s"The key of $subject isn't one")))
            .tupleLeft(Tag.parse(subject))
      .map(_.toMap)

object PostgresKeyStore:
  /** A key store on its own pool of `config.keyPoolSize` connections to the schema `config` names. It touches the
    * database only once it is used, and needs the schema migrated by then, which acquiring a store's backend does: a
    * store acquires its key store first, and refuses a database without the extensions it needs before either touches
    * it.
    */
  def apply[F[_]](config: PostgresConfig)(using Async[F]): Resource[F, KeyStore[F]] =
    for
      sessions <- PostgresBackend.pool(config, config.keyPoolSize)
      random <- Resource.eval(SecureRandom.javaSecuritySecureRandom[F])
    yield new PostgresKeyStore(sessions, config, random)
