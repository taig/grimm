package io.taig.grimm.store

import cats.Functor
import cats.effect.Clock
import cats.syntax.all.*

import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

/** A date-time as every store compares it: the instant an RFC 3339 `date-time` names, truncated to the microsecond
  * Postgres keeps, from `0001-01-01T00:00:00Z` through `9999-12-31T23:59:59.999999Z`. Its canonical text is that
  * instant in UTC with exactly six fraction digits, which has one width, so it compares code point by code point in
  * chronological order, and which Postgres reads as a `timestamptz` without rounding.
  */
private[store] object DateTime:
  /** The earliest instant every store holds alike: Postgres has no year 0. */
  val earliest: Instant = Instant.parse("0001-01-01T00:00:00Z")

  /** The latest instant whose canonical text keeps four year digits. */
  val latest: Instant = Instant.parse("9999-12-31T23:59:59.999999Z")

  /** `instant` as every store keeps it: truncated to the microsecond. */
  def truncated(instant: Instant): Instant = instant.truncatedTo(ChronoUnit.MICROS)

  /** The clock's time, as every store keeps it. `Clock#realTimeInstant` exists on the JVM only. */
  def now[F[_]: Functor](using clock: Clock[F]): F[Instant] =
    clock.realTime.map(time => truncated(Instant.EPOCH.plusNanos(time.toNanos)))

  /** Whether every store holds `instant`, once it is [[truncated]]. */
  def held(instant: Instant): Boolean =
    val kept = truncated(instant)
    !kept.isBefore(earliest) && !kept.isAfter(latest)

  private val format: DateTimeFormatter =
    DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC)

  /** The canonical text of the date-time `text`, with any offset, or why it has none. */
  def canonical(text: String): Either[String, String] =
    Either
      .catchNonFatal(OffsetDateTime.parse(text).toInstant)
      .leftMap(_ => s"$text isn't a date-time")
      .flatMap(print)

  /** The canonical text of `instant`, truncated to the microsecond, unless it lies outside what every store holds. */
  def print(instant: Instant): Either[String, String] =
    Either.cond(
      held(instant),
      format.format(truncated(instant)),
      s"The date-time $instant lies outside $earliest through $latest"
    )

  /** The instant the canonical text `text` names. */
  def parse(text: String): Either[String, Instant] =
    Either.catchNonFatal(OffsetDateTime.parse(text).toInstant).leftMap(_ => s"$text isn't a date-time")
