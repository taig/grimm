package io.taig.grimm.store

import cats.Functor
import cats.effect.Clock
import cats.syntax.all.*
import io.taig.grimm.DateTime

import java.time.Duration
import java.time.Instant
import scala.concurrent.duration.DurationLong
import scala.concurrent.duration.FiniteDuration

private[store] object Time:
  /** The clock's time, as every store keeps it. `Clock#realTimeInstant` exists on the JVM only. */
  def now[F[_]: Functor](using clock: Clock[F]): F[Instant] =
    clock.realTime.map(time => DateTime.truncated(Instant.EPOCH.plusNanos(time.toNanos)))

  /** How long it is from `start` to `end`, or nothing if that came first, as with the clocks of two nodes it may. */
  def between(start: Instant, end: Instant): FiniteDuration =
    Duration.between(start, end).toNanos.max(0).nanoseconds
