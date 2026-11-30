package io.taig.grimm.store

import io.taig.grimm.Tag

/** Where the key of each data subject is kept, and where a tombstone remains once that key is destroyed (ADR 0014).
  * Subjects are named by their tags, `User:42`.
  *
  * The tombstone is what keeps an erased subject erased: a key is never created for a tombstoned subject again, so no
  * personal value of it can be written readable after its erasure.
  */
trait KeyStore[F[_]]:
  /** The key of each of `subjects`, created for those that have none yet. A tombstoned subject is refused as a
    * [[Defect.Erased]] raised in `F`.
    */
  def createOrGet(subjects: Set[Tag]): F[Map[Tag, Key]]

  /** The key, or the tombstone, of each of `subjects`. A subject with neither is a [[Defect.MissingKey]] raised in `F`,
    * never read as shredded: a key store that lost a key is noticed.
    */
  def get(subjects: Set[Tag]): F[Map[Tag, KeyStore.Entry]]

  /** Destroys the key of `subject`, leaving a tombstone, even when it had no key yet. Destroying it again changes
    * nothing.
    */
  def destroy(subject: Tag): F[Unit]

object KeyStore:
  /** What a key store holds for a subject. */
  enum Entry:
    /** The subject's key, which its personal values are encrypted under. */
    case Present(key: Key)

    /** The subject's key was destroyed: its personal values read shredded. */
    case Tombstone
