package io.taig.grimm.store

import cats.Monad
import cats.effect.Clock
import cats.effect.std.SecureRandom
import cats.syntax.all.*

import java.util.UUID
import scala.util.hashing.MurmurHash3

/** Mints UUIDv7 identifiers: the Unix time in milliseconds, then random bits, so ids sort roughly by creation. */
final private class Ids[F[_]: Monad](random: SecureRandom[F])(using clock: Clock[F]):
  def next: F[UUID] = (clock.realTime, random.nextLong, random.nextLong).mapN: (time, high, low) =>
    val milliseconds = time.toMillis & 0xffffffffffffL
    // 48 bits of time, the version 7 and 12 random bits, then the variant 10 and 62 random bits
    UUID((milliseconds << 16) | 0x7000L | (high & 0xfffL), (low & 0x3fffffffffffffffL) | Long.MinValue)

private object Ids:
  /** The identifier the `supply` of the command the automation `automation` issues for the event `trigger` is minted
    * as, the same every time that event is delivered: the trigger's id masked by a hash of the two names, as a version
    * 8 UUID. For one automation and supply, distinct triggers that the store minted, UUIDv7s, give distinct
    * identifiers, since only their version and variant bits are overwritten, and no identifier is a UUIDv7 that
    * [[Ids#next]] mints.
    */
  def derived(trigger: UUID, automation: String, supply: String): UUID =
    val name = s"$automation\u0000$supply"
    def half(seed: Int) =
      (MurmurHash3.stringHash(name, seed).toLong << 32) | (MurmurHash3.stringHash(name, seed + 1).toLong & 0xffffffffL)
    val most = trigger.getMostSignificantBits ^ half(1)
    val least = trigger.getLeastSignificantBits ^ half(3)
    // The version 8 in place of the trigger's, and the variant 10
    UUID((most & ~0xf000L) | 0x8000L, (least & 0x3fffffffffffffffL) | Long.MinValue)
