package io.taig.grimm.store

import cats.Functor
import cats.effect.Clock
import cats.syntax.all.*
import io.taig.grimm.DateTime

import java.time.Instant

private[store] object Time:
  /** The clock's time, as every store keeps it. `Clock#realTimeInstant` exists on the JVM only. */
  def now[F[_]: Functor](using clock: Clock[F]): F[Instant] =
    clock.realTime.map(time => DateTime.truncated(Instant.EPOCH.plusNanos(time.toNanos)))
