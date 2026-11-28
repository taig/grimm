// SKETCH — does not compile. The identifiers, as opaque types.
//
// This file holds nothing but the opaque types and their companions. A top-level opaque type is transparent to every
// top-level definition in its own file, so any other code here could mix identifiers up. Each schema lives in its
// companion, the one place that has to see through the type.

package sample

import io.taig.otter.Json
import json.*

import java.util.UUID

opaque type ConferenceId = UUID

object ConferenceId:
  def apply(value: UUID): ConferenceId = value
  val schema: Json.Primitive.Text[ConferenceId] = uuid.to[ConferenceId]

opaque type SessionId = UUID

object SessionId:
  def apply(value: UUID): SessionId = value
  val schema: Json.Primitive.Text[SessionId] = uuid.to[SessionId]

opaque type UserId = UUID

object UserId:
  def apply(value: UUID): UserId = value
  val schema: Json.Primitive.Text[UserId] = uuid.to[UserId]

opaque type SpeakerId = UUID

object SpeakerId:
  def apply(value: UUID): SpeakerId = value
  val schema: Json.Primitive.Text[SpeakerId] = uuid.to[SpeakerId]

opaque type RegistrationId = UUID

object RegistrationId:
  def apply(value: UUID): RegistrationId = value
  val schema: Json.Primitive.Text[RegistrationId] = uuid.to[RegistrationId]

opaque type VoucherId = UUID

object VoucherId:
  def apply(value: UUID): VoucherId = value
  val schema: Json.Primitive.Text[VoucherId] = uuid.to[VoucherId]

/** The identity provider's subject, `google|1234`. */
opaque type IdentityId = String

object IdentityId:
  def apply(value: String): IdentityId = value
  val schema: Json.Primitive.Text[IdentityId] = text.to[IdentityId]

/** What an attendee types in to redeem a voucher. */
opaque type RedemptionCode = String

object RedemptionCode:
  def apply(value: String): RedemptionCode = value
  val schema: Json.Primitive.Text[RedemptionCode] = text.to[RedemptionCode]

/** A slug without its ordinal. It never ends in `-<digits>`, otherwise base `devconf-2` and ordinal 2 of base
  * `devconf` would print the same slug (red-team finding 8). `parse` enforces it.
  */
opaque type BaseSlug = String

object BaseSlug:
  def apply(value: String): BaseSlug = value
  val schema: Json.Primitive.Text[BaseSlug] = text.emap(parse)(identity)
