package io.taig.grimm.store

import io.taig.grimm.Emitted

import java.time.Instant

/** An event of a history that an [[Import]] takes in: the `event`, the time it really happened, which it is `recorded`
  * at, and its own `metadata`.
  *
  * It is typed by the event and not by its event type's name alone, which the compiler would widen to any text wherever
  * an imported event isn't written right where the import takes it.
  */
final case class Imported[+E <: Emitted[String], +M](event: E, recorded: Instant, metadata: M)
