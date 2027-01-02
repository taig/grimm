package io.taig.grimm.store

import cats.Monad
import cats.effect.Clock
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import io.taig.grimm.Position

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.UUID
import scala.util.hashing.MurmurHash3

/** Mints UUIDv7 identifiers: the Unix time in milliseconds, then random bits, so ids sort roughly by creation. */
final private class Ids[F[_]: Monad](random: SecureRandom[F])(using clock: Clock[F]):
  val next: F[UUID] = (clock.realTime, random.nextLong, random.nextLong).mapN: (time, high, low) =>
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
    version8(most, least)

  /** Which of its two commands a job issues for a row. */
  enum Issued(val name: String):
    /** The one that every attempt issues. */
    case Attempt extends Issued("attempt")

    /** The last one, which gives the row up. */
    case GivingUp extends Issued("givingUp")

  /** The identifier the `supply` of the command that the job `job` issues, which is its `issued` one, is minted as for
    * the row with the printed `key` whose last event is at `position`, the same every time the job does so, as a
    * version 8 UUID. A key is text of any length, which no mask can keep apart, so this is the start of a SHA-256 hash
    * of them all, each with its length before it, so that no two lists of them read the same.
    */
  def derived(job: String, issued: Issued, key: List[String], position: Position, supply: String): UUID =
    val digest = MessageDigest.getInstance("SHA-256")
    (List(job, issued.name, position.value.toString, supply) ++ key)
      .map(_.getBytes(StandardCharsets.UTF_8))
      .foreach: part =>
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(part.length).array)
        digest.update(part)
    val hash = ByteBuffer.wrap(digest.digest)
    version8(hash.getLong, hash.getLong)

  /** The version 8 UUID of the bits `most` and `least`, those of its version and its variant 10 overwritten. */
  private def version8(most: Long, least: Long): UUID =
    UUID((most & ~0xf000L) | 0x8000L, (least & 0x3fffffffffffffffL) | Long.MinValue)
