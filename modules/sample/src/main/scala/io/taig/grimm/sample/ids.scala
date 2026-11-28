package io.taig.grimm.sample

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

opaque type UserId = UUID

object UserId:
  def apply(value: UUID): UserId = value
  val schema: Json.Primitive.Text[UserId] = uuid

opaque type RegistrationId = UUID

object RegistrationId:
  def apply(value: UUID): RegistrationId = value
  val schema: Json.Primitive.Text[RegistrationId] = uuid
