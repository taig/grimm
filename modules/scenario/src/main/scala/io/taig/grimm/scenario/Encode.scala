package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.Emitted
import io.taig.grimm.Rejected
import io.taig.grimm.Rejection
import io.taig.otter.JsonCirce

/** Typed values as the JSON a scenario holds, written through their declarations' schemas. */
private object Encode:
  def apply[A](schema: io.taig.otter.Json[A], value: A): Json = JsonCirce.encoder(schema)(value)

  def event(emitted: Emitted[String], metadata: Json): Outcome.Event = Outcome.Event(
    eventType = emitted.eventType.name,
    data = Encode(emitted.eventType.schema, emitted.data),
    tags = emitted.tags.map(_.show),
    metadata = metadata
  )

  def rejection(rejected: Rejected[String]): Outcome.Rejected = rejected match
    case plain: Rejection.Plain[?] => Outcome.Rejected(plain.name, data = None)
    case data: Rejected.Of[?, ?]   => withData(data)

  private def withData[N <: String, A](rejected: Rejected.Of[N, A]): Outcome.Rejected =
    Outcome.Rejected(rejected.rejection.name, Some(Encode(rejected.rejection.schema, rejected.data)))
