package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Emitted
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.grimm.KeyOrder
import io.taig.grimm.Metadata
import io.taig.grimm.Recorded
import io.taig.otter.JsonCirce

import scala.NamedTuple.AnyNamedTuple
import scala.collection.immutable.SortedMap

/** A scenario's JSON as typed values, read through the declarations of the event model it runs with. Every failure
  * means the scenario doesn't fit the model, and says why.
  */
private object Decode:
  def apply[A](schema: io.taig.otter.Json.Reader[A], json: io.circe.Json, what: String): Either[String, A] =
    JsonCirce.decoder(schema).decodeJson(json).leftMap(failure => s"Can't decode the $what: ${failure.getMessage}")

  /** A stored event as its event type in `events` reads it: by the reader of the version it is stored in, then upcast
    * to the current version, with the metadata it is stored with, both with the keys of their objects in the order
    * every store keeps them in (ADR 0040).
    */
  def event[M](events: Events[?, ?], metadata: Metadata[M], event: Given): Either[String, (Emitted[String], M)] =
    for
      eventType <- eventType(events, event.eventType, event.version)
      decodedMetadata <- Decode(metadata.schema, KeyOrder(event.metadata), s"metadata of ${event.eventType}")
      emitted <- current(eventType, event, decodedMetadata)
    yield (emitted, decodedMetadata)

  /** The event type named `name` in `events`, if it has a version `version`. */
  def eventType(events: Events[?, ?], name: String, version: Int): Either[String, EventType[?, ?, ?]] =
    for
      eventType <- events.find(name).toRight(s"Unknown event type $name")
      _ <- eventType.reading(version)
    yield eventType

  private def current[A](eventType: EventType[?, A, ?], event: Given, metadata: Any): Either[String, Emitted[String]] =
    val data = KeyOrder(event.data)
    val decode: [S] => io.taig.otter.Json.Reader[S] => Either[String, S] =
      [S] => (reader: io.taig.otter.Json.Reader[S]) => Decode(reader, data, event.eventType)
    eventType.read(event.version, Recorded(event.id, event.recorded, metadata))(decode).map(Emitted(eventType, _))

  /** The supplied values as the named tuple `decide` receives, in the order the command declares them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def supplied[Sup <: AnyNamedTuple](
      command: Command[?, ?, ?, ?, ?, ?, Sup, ?],
      supplied: SortedMap[String, io.circe.Json]
  ): Either[String, Sup] =
    command.supplies
      .traverse: (name, supply) =>
        supplied.get(name).toRight(s"No value supplied for $name").flatMap(Decode(supply.schema, _, name))
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])
