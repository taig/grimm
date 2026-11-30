package io.taig.grimm.store

import cats.Functor
import cats.effect.std.SecureRandom
import cats.syntax.all.*

/** The AES-256 key of one data subject: 32 random bytes. An immutable array, so it never prints its bytes. */
opaque type Key = IArray[Byte]

object Key:
  /** How many bytes a key has: 256 bits. */
  val Size: Int = 32

  /** A new key, drawn from `random`. */
  def generate[F[_]: Functor](random: SecureRandom[F]): F[Key] = random.nextBytes(Size).map(IArray.unsafeFromArray)

  /** The key a key store stored as `bytes`, if it has the size of one. */
  def stored(bytes: Array[Byte]): Option[Key] = Option.when(bytes.length == Size)(IArray.from(bytes))

  extension (key: Key)
    /** The key's bytes, to store or to encrypt with. */
    def bytes: IArray[Byte] = key

    /** A copy of the key's bytes, for an API that takes an array. */
    def toArray: Array[Byte] = Array.from(key)
