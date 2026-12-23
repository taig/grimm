package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

// The identifiers of the fixture's clubs, opaque as an application's are, and in a file of their own because a
// top-level opaque type is transparent to every top-level definition in its own file. Nothing outside can tell what one
// is made of, so whatever finds the keys in a path's value has to work without knowing.

opaque type ClubId = String

object ClubId:
  def apply(value: String): ClubId = value
  val schema: Json.Primitive.Text[ClubId] = string

opaque type MembershipId = String

object MembershipId:
  def apply(value: String): MembershipId = value
  val schema: Json.Primitive.Text[MembershipId] = string
