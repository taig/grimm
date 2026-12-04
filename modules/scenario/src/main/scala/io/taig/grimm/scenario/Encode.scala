package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.Automation
import io.taig.grimm.Conflict
import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Port
import io.taig.grimm.Reaction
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

  /** `reaction`, what one step of `automation` led to, as a scenario states it: its request written through the
    * request schema of the port it calls, and what its command was accepted with by `accepted`. A conflict is written
    * like a rejection, named `Conflict`, with no data.
    */
  def reaction[A](
      reaction: Reaction[Any, A],
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?],
      accepted: A => Either[String, List[Outcome.Event]]
  ): Either[String, Outcome.Reacted] =
    // An automation that calls no port makes no request, so it never writes one
    val writeRequest = automation.port.fold[Any => Json](_ => Json.Null)(request)
    reaction match
      case Reaction.Idle                      => Right(Outcome.Idle)
      case Reaction.Skipped(asked)            => Right(Outcome.Skipped(asked.map(writeRequest)))
      case Reaction.Called(asked)             => Right(Outcome.Called(writeRequest(asked)))
      case Reaction.Unanswered(asked, _)      => Right(Outcome.Unanswered(writeRequest(asked)))
      case Reaction.Issued(asked, acceptance) => accepted(acceptance).map(Outcome.Issued(asked.map(writeRequest), _))
      case Reaction.Dropped(asked, outcome)   => Right(dropped(asked.map(writeRequest), outcome))
      case Reaction.Undropped(asked, outcome) => Right(undropped(asked.map(writeRequest), outcome))

  /** A request of `port`, written through its request schema. */
  def request(port: Port[?, ?, ?]): Any => Json = port match
    case port: Port[?, q, ?] => typed[q](port)

  // The automation built the request through the port's declaration, so it is a `Q`
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def typed[Q](port: Port[?, Q, ?]): Any => Json = request => Encode(port.request, request.asInstanceOf[Q])

  /** `outcome`, which an automation drops, after it made `request` of its port, if it made one. */
  def dropped(request: Option[Json], outcome: Rejected[String] | Conflict): Outcome.Dropped =
    val encoded = ended(outcome)
    Outcome.Dropped(request, encoded.rejection, encoded.data)

  /** `outcome`, which an automation doesn't drop, after it made `request` of its port, if it made one. */
  def undropped(request: Option[Json], outcome: Rejected[String] | Conflict): Outcome.Undropped =
    val encoded = ended(outcome)
    Outcome.Undropped(request, encoded.rejection, encoded.data)

  /** What a command an automation issued ended in, but acceptance: a rejection, or a conflict named `Conflict`. */
  private def ended(outcome: Rejected[String] | Conflict): Outcome.Rejected = outcome match
    case _: Conflict                => Outcome.Rejected(Automation.conflict, data = None)
    case rejected: Rejected[String] => rejection(rejected)

  def rejection(rejected: Rejected[String]): Outcome.Rejected = rejected match
    case plain: Rejection.Plain[?] => Outcome.Rejected(plain.name, data = None)
    case data: Rejected.Of[?, ?]   => withData(data)

  private def withData[N <: String, A](rejected: Rejected.Of[N, A]): Outcome.Rejected =
    Outcome.Rejected(rejected.rejection.name, Some(Encode(rejected.rejection.schema, rejected.data)))
