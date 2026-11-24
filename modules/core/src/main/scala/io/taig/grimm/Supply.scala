package io.taig.grimm

import io.taig.otter.Json

import java.time.Instant

/** A value the runtime supplies to `decide`, the same across conflict retries so a retried decision stays
  * deterministic. A scenario pins it instead.
  */
sealed trait Supply[A]:
  def schema: Json[A]

object Supply:
  /** The time the command is executed. */
  final class Now private[grimm] (val schema: Json[Instant]) extends Supply[Instant]

  /** A new identifier, minted from a fresh UUID printed through `schema`. */
  final class Fresh[A] private[grimm] (val schema: Json.Primitive.Text[A]) extends Supply[A]

  type Value[X] = X match
    case Supply[a] => a
