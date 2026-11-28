package io.taig.grimm.store

import cats.Monad
import cats.effect.Clock
import cats.effect.std.SecureRandom
import cats.syntax.all.*

import java.util.UUID

/** Mints UUIDv7 identifiers: the Unix time in milliseconds, then random bits, so ids sort roughly by creation. */
final private class Ids[F[_]: Monad](random: SecureRandom[F])(using clock: Clock[F]):
  def next: F[UUID] = (clock.realTime, random.nextLong, random.nextLong).mapN: (time, a, b) =>
    val milliseconds = time.toMillis & 0xffffffffffffL
    // 48 bits of time, the version 7 and 12 random bits, then the variant 10 and 62 random bits
    UUID((milliseconds << 16) | 0x7000L | (a & 0xfffL), (b & 0x3fffffffffffffffL) | Long.MinValue)
