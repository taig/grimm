package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Rejected
import io.taig.grimm.Rejection
import io.taig.otter.JsonCirce

/** Typed values as the JSON a scenario holds, written through their declarations' schemas. */
private object Encode:
  def apply[A](schema: io.taig.otter.Json[A], value: A): Json = JsonCirce.encoder(schema)(value)

  def event(emitted: Emitted[String], metadata: Json): Outcome.Event = Outcome.Event(
    eventType = emitted.eventType.name,
    data = data(emitted),
    tags = emitted.tags.map(_.show),
    metadata = metadata
  )

  /** An event's data, written in its type's current version. */
  def data(emitted: Emitted[String]): Json = Encode(emitted.eventType.schema, emitted.data)

  /** An event as a store appended it, written back through its event type in `events` and the `metadata` schema. */
  def envelope[M](events: Events[?, ?], metadata: Metadata[M], event: Event[Any, M]): Either[String, Outcome.Event] =
    events
      .find(event.eventType)
      .toRight(s"Unknown event type ${event.eventType}")
      .map: eventType =>
        Outcome.Event(
          eventType = event.eventType,
          data = data(eventType, event.data),
          tags = event.tags.map(_.show),
          metadata = Encode(metadata.schema, event.metadata)
        )

  // An envelope's data was decoded through, or emitted as, the event type its type names
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def data[A](eventType: EventType[?, A, ?], value: Any): Json = Encode(eventType.schema, value.asInstanceOf[A])

  /** The `arguments` of `lookup`, one per filter, written through the filters' schemas. */
  def arguments[A](lookup: Lookup[?, ?, ?, A, ?], arguments: A): List[Json] =
    lookup.arguments(arguments)([X] => (schema: io.taig.otter.Json[X], argument: X) => Encode(schema, argument))

  /** `rejected`, which an automation drops, after it made `request` of its port, if it made one. */
  def dropped(request: Option[Json], rejected: Rejected[String]): Outcome.Dropped =
    val encoded = rejection(rejected)
    Outcome.Dropped(request, encoded.rejection, encoded.data)

  /** `rejected`, which an automation doesn't drop, after it made `request` of its port, if it made one. */
  def undropped(request: Option[Json], rejected: Rejected[String]): Outcome.Undropped =
    val encoded = rejection(rejected)
    Outcome.Undropped(request, encoded.rejection, encoded.data)

  def rejection(rejected: Rejected[String]): Outcome.Rejected = rejected match
    case plain: Rejection.Plain[?] => Outcome.Rejected(plain.name, data = None)
    case data: Rejected.Of[?, ?]   => withData(data)

  private def withData[N <: String, A](rejected: Rejected.Of[N, A]): Outcome.Rejected =
    Outcome.Rejected(rejected.rejection.name, Some(Encode(rejected.rejection.schema, rejected.data)))
