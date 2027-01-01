package io.taig.grimm.scenario

import io.circe.Json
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
import io.taig.grimm.Supply
import io.taig.otter.JsonCirce

import scala.NamedTuple.AnyNamedTuple
import scala.collection.immutable.SortedMap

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

  /** The `supplied` values of a command that is supplied `supplies`, by name, each written through its schema. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def supplied[Sup <: AnyNamedTuple](supplies: List[(String, Supply[?])], supplied: Sup): SortedMap[String, Json] =
    def encode[A](supply: Supply[A], value: Any): Json = Encode(supply.schema, value.asInstanceOf[A])
    // A named tuple is a tuple at run time, its values in the order `supplies` declared them
    val values = supplied.asInstanceOf[Product].productIterator.toList
    SortedMap.from(supplies.zip(values).map { case ((name, supply), value) => name -> encode(supply, value) })

  /** What `counting` says of each element in `counts`, written through its schemas. */
  def counts[E, C](counting: Lookup.Counting[?, E, C], counts: Map[E, C]): List[Outcome.Count] =
    counts.toList.map: (element, said) =>
      val (count, highest) =
        counting.written(said)([X] => (schema: io.taig.otter.Json[X], value: X) => Encode(schema, value))
      Outcome.Count(Encode(counting.per.element, element), count, highest)

  /** `reaction`, what one step of an automation or a job led to, as a scenario states it: its request written through
    * the request schema of `port`, which it calls, if any, and what its command was accepted with by `accepted`.
    */
  def reaction[A](
      reaction: Reaction[Any, A],
      port: Option[Port[?, ?, ?]],
      accepted: A => Either[String, List[Outcome.Event]]
  ): Either[String, Outcome.Reacted] =
    // What calls no port makes no request, so it never writes one
    val writeRequest = port.fold[Any => Json](_ => Json.Null)(request)
    reaction match
      case Reaction.Idle                       => Right(Outcome.Idle)
      case Reaction.Skipped(asked)             => Right(Outcome.Skipped(asked.map(writeRequest)))
      case Reaction.Called(asked)              => Right(Outcome.Called(writeRequest(asked)))
      case Reaction.Unanswered(asked, _)       => Right(Outcome.Unanswered(writeRequest(asked)))
      case Reaction.Issued(asked, acceptance)  => accepted(acceptance).map(Outcome.Issued(asked.map(writeRequest), _))
      case Reaction.Dropped(asked, rejected)   => Right(dropped(asked.map(writeRequest), rejected))
      case Reaction.Undropped(asked, rejected) => Right(undropped(asked.map(writeRequest), rejected))

  /** A request of `port`, written through its request schema. */
  def request(port: Port[?, ?, ?]): Any => Json = port match
    case port: Port[?, q, ?] => typed[q](port)

  // The step built the request through the port's declaration, so it is a `Q`
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def typed[Q](port: Port[?, Q, ?]): Any => Json = request => Encode(port.request, request.asInstanceOf[Q])

  /** `rejected`, which an automation or a job drops, after it made `request` of its port, if it made one. */
  def dropped(request: Option[Json], rejected: Rejected[String]): Outcome.Dropped =
    val encoded = rejection(rejected)
    Outcome.Dropped(request, encoded.rejection, encoded.data)

  /** `rejected`, which an automation or a job doesn't drop, after it made `request` of its port, if it made one. */
  def undropped(request: Option[Json], rejected: Rejected[String]): Outcome.Undropped =
    val encoded = rejection(rejected)
    Outcome.Undropped(request, encoded.rejection, encoded.data)

  def rejection(rejected: Rejected[String]): Outcome.Rejected = rejected match
    case plain: Rejection.Plain[?] => Outcome.Rejected(plain.name, data = None)
    case data: Rejected.Of[?, ?]   => withData(data)

  private def withData[N <: String, A](rejected: Rejected.Of[N, A]): Outcome.Rejected =
    Outcome.Rejected(rejected.rejection.name, Some(Encode(rejected.rejection.schema, rejected.data)))
