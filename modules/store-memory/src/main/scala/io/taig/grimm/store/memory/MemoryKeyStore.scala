package io.taig.grimm.store.memory

import cats.effect.Ref
import cats.effect.Sync
import cats.effect.std.Mutex
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import io.taig.grimm.Tag
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore

/** The key store that keeps each subject's key, or its tombstone, in memory: `None` is a tombstone. Like the
  * [[MemoryDatabase]] it belongs to, it outlives every store acquired over it.
  */
final class MemoryKeyStore[F[_]] private (
    keys: Ref[F, Map[Tag, Option[Key]]],
    lock: Mutex[F],
    random: SecureRandom[F]
)(using F: Sync[F])
    extends KeyStore[F]:
  override def createOrGet(subjects: Set[Tag]): F[Map[Tag, Key]] =
    lock.lock.surround:
      keys.get.flatMap: stored =>
        subjects.find(stored.get(_).exists(_.isEmpty)) match
          case Some(erased) => F.raiseError(Defect.Erased(erased))
          case None         =>
            subjects.toList
              .traverse(subject => stored.get(subject).flatten.fold(Key.generate(random))(F.pure).tupleLeft(subject))
              .flatMap: created =>
                keys.set(stored ++ created.map((subject, key) => subject -> Some(key))).as(created.toMap)

  override def get(subjects: Set[Tag]): F[Map[Tag, KeyStore.Entry]] =
    keys.get.flatMap: stored =>
      subjects.toList
        .traverse: subject =>
          stored
            .get(subject)
            .map(_.fold(KeyStore.Entry.Tombstone)(KeyStore.Entry.Present(_)))
            .liftTo[F](Defect.MissingKey(subject))
            .tupleLeft(subject)
        .map(_.toMap)

  override def destroy(subject: Tag): F[Unit] = lock.lock.surround(keys.update(_.updated(subject, None)))

object MemoryKeyStore:
  /** A key store without keys or tombstones. */
  def empty[F[_]](using F: cats.effect.Async[F]): F[MemoryKeyStore[F]] =
    (Ref.of[F, Map[Tag, Option[Key]]](Map.empty), Mutex[F], SecureRandom.javaSecuritySecureRandom[F])
      .mapN(new MemoryKeyStore(_, _, _))
