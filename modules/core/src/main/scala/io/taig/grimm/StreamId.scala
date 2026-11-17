package io.taig.grimm

/** Identifies one event stream: the log belonging to a single aggregate instance.
  *
  * Event sourcing partitions the log per instance rather than keeping one global log. That partition is what makes
  * replay affordable and what gives optimistic concurrency something small to guard.
  *
  * There is no aggregate name in here: an `EventStore[Event]` is typed, so each aggregate type already has its own
  * store, and namespacing is structural rather than encoded in the identifier.
  */
opaque type StreamId = String

object StreamId:
  def apply(value: String): StreamId = value

  extension (id: StreamId) def value: String = id
