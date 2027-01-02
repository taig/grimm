package io.taig.grimm.sample

import cats.Order
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

import java.util.UUID

// Nothing but the identifiers and their companions. A top-level opaque type is transparent to every top-level
// definition in its own file, so any other code here could mix them up. Each schema lives in its companion, the one
// place that has to see through the type.

opaque type ConferenceId = UUID

object ConferenceId:
  def apply(value: UUID): ConferenceId = value
  val schema: Json.Primitive.Text[ConferenceId] = uuid

opaque type SessionId = UUID

object SessionId:
  def apply(value: UUID): SessionId = value
  val schema: Json.Primitive.Text[SessionId] = uuid

  /** Sessions in the order of their ids, so a map keyed by them is written the same way every time. */
  given Order[SessionId] = Order.fromComparable[UUID]

  /** The same order, for the standard library's sorted collections. */
  given Ordering[SessionId] = Order[SessionId].toOrdering

opaque type UserId = UUID

object UserId:
  def apply(value: UUID): UserId = value
  val schema: Json.Primitive.Text[UserId] = uuid

/** A speaker, who has no account: a data subject of their own. */
opaque type SpeakerId = UUID

object SpeakerId:
  def apply(value: UUID): SpeakerId = value
  val schema: Json.Primitive.Text[SpeakerId] = uuid

opaque type RegistrationId = UUID

object RegistrationId:
  def apply(value: UUID): RegistrationId = value
  val schema: Json.Primitive.Text[RegistrationId] = uuid

opaque type VoucherId = UUID

object VoucherId:
  def apply(value: UUID): VoucherId = value
  val schema: Json.Primitive.Text[VoucherId] = uuid

opaque type RecordingId = UUID

object RecordingId:
  def apply(value: UUID): RecordingId = value
  val schema: Json.Primitive.Text[RecordingId] = uuid

/** The identity provider's subject, such as `google|1234`. */
opaque type IdentityId = String

object IdentityId:
  def apply(value: String): IdentityId = value
  val schema: Json.Primitive.Text[IdentityId] = string

/** What an attendee types in to redeem a voucher. */
opaque type RedemptionCode = String

object RedemptionCode:
  def apply(value: String): RedemptionCode = value
  val schema: Json.Primitive.Text[RedemptionCode] = string

/** A slug without its ordinal: lowercase words of letters and digits joined by hyphens, never ending in `-<digits>`.
  * Otherwise base `devconf-2` and ordinal 2 of base `devconf` would print as the same slug, and a constraint matches a
  * value as its printed tag.
  */
opaque type BaseSlug = String

object BaseSlug:
  private val words = "[a-z0-9]+(-[a-z0-9]+)*".r
  private val numbered = ".*-[0-9]+".r

  def parse(text: String): Either[String, BaseSlug] =
    Either.cond(words.matches(text) && !numbered.matches(text), text, s"Not a slug base: $text")

  extension (base: BaseSlug) def value: String = base

  val schema: Json.Primitive.Text[BaseSlug] = codec("slugBase", parse, identity)
