package io.taig.grimm

import io.taig.grimm.Fixture.*

/** The rejections that checks shared by several commands of the library lead to, a group for each check. */
object Checks:
  /** The member has to be one the library knows, and not suspended. */
  object MemberPresence:
    val Unknown = rejection("MemberUnknown")
    val Suspended = rejection("MemberSuspended", memberId)

    val refusals = (MemberPresence.Unknown, MemberPresence.Suspended)
    type Refusals = Rejection.Values[refusals.type]

  /** The shelf has to be one the library built, with a place free. */
  object ShelfPresence:
    val Unknown = rejection("ShelfUnknown")

    val refusals = (ShelfPresence.Unknown, ShelfFull)
    type Refusals = Rejection.Values[refusals.type]

  /** A group of groups: the member and the shelf, and that the member isn't banned from it. */
  val visiting = (MemberPresence.refusals, (ShelfPresence.refusals, Banned))
