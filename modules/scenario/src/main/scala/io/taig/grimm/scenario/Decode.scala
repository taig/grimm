package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Emitted
import io.taig.grimm.EventType
import io.taig.grimm.Events
import io.taig.otter.JsonCirce

import scala.NamedTuple.AnyNamedTuple

/** A scenario's JSON as typed values, read through the declarations of the event model it runs with. Every failure
  * means the scenario doesn't fit the model, and says why.
  */
private object Decode:
  def apply[A](schema: io.taig.otter.Json[A], json: io.circe.Json, what: String): Either[String, A] =
    JsonCirce.decoder(schema).decodeJson(json).leftMap(failure => s"Can't decode the $what: ${failure.getMessage}")

  /** An event of the history as its event type in `events` reads it, at the one version it has so far. */
  def event(events: Events[?, ?], event: Given): Either[String, Emitted[String]] =
    eventType(events, event.eventType, event.version).flatMap(emit(_, event))

  /** The event type named `name` in `events`, if it has a version `version`. */
  def eventType(events: Events[?, ?], name: String, version: Int): Either[String, EventType[?, ?, ?]] =
    for
      eventType <- events.find(name).toRight(s"Unknown event type $name")
      _ <- Either.cond(version == eventType.version, (), s"$name has no version $version, only ${eventType.version}")
    yield eventType

  private def emit[A](eventType: EventType[?, A, ?], event: Given): Either[String, Emitted[String]] =
    Decode(eventType.schema, event.data, event.eventType).map(Emitted(eventType, _))

  /** The supplied values as the named tuple `decide` receives, in the order the command declares them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def supplied[Sup <: AnyNamedTuple](command: Command[?, ?, ?, ?, ?, ?, Sup, ?], when: When): Either[String, Sup] =
    command.supplies
      .traverse: (name, supply) =>
        when.supplied.get(name).toRight(s"No value supplied for $name").flatMap(Decode(supply.schema, _, name))
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])
