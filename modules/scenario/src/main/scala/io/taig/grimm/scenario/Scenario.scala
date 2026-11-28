package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm

import java.time.Instant
import java.util.UUID

/** One example of the domain's behaviour, written as data and tied to exactly one element of the event model: given
  * these events, when this happens, then this is the outcome.
  *
  * Payloads are held as JSON, the same documents a backend moves, under a typed builder that checks them against the
  * declarations at compile time. Tags are never written by hand: they are derived from the data when the scenario runs.
  */
sealed trait Scenario:
  def title: String

  /** The id of the element of the event model the scenario is tied to, such as `command:RegisterForSession`. */
  def element: String

object Scenario:
  /** A scenario of a command: the events before it, the input it is executed with, and whether it is accepted or
    * rejected.
    */
  final case class Command(
      command: grimm.Command[?, ?, ?, ?, ?, ?, ?, ?],
      title: String,
      history: List[Given],
      when: When,
      expected: Outcome
  ) extends Scenario:
    override def element: String = s"command:${command.name}"

/** An event of a scenario's history, at the version its data is written in. Its id and time recorded are pinned, so
  * nothing in a scenario is random.
  */
final case class Given(eventType: String, version: Int, data: Json, metadata: Json, id: UUID, recorded: Instant)

/** What a command is executed with: its input, the caller's metadata and every supplied value, pinned by name. */
final case class When(input: Json, metadata: Json, supplied: Map[String, Json])

/** The outcome of a command, expected or observed. Event ids, times recorded and positions are not part of it, so
  * comparing two outcomes ignores them.
  */
enum Outcome:
  case Accepted(events: List[Outcome.Event], reply: Json)
  case Rejected(rejection: String, data: Option[Json])

  /** The outcome as one JSON document, for a reader comparing an expected and an actual outcome. */
  def toJson: Json = this match
    case Outcome.Accepted(events, reply) =>
      Json.obj(
        "accepted" -> Json.obj(
          "events" -> Json.arr(events.map(_.toJson)*),
          "reply" -> reply
        )
      )
    case Outcome.Rejected(rejection, data) =>
      Json.obj("rejected" -> Json.obj("rejection" -> Json.fromString(rejection), "data" -> data.getOrElse(Json.Null)))

object Outcome:
  /** An emitted event, with the tags derived from its data and the metadata it was stamped with. */
  final case class Event(eventType: String, data: Json, tags: List[String], metadata: Json):
    def toJson: Json = Json.obj(
      "type" -> Json.fromString(eventType),
      "data" -> data,
      "tags" -> Json.arr(tags.map(Json.fromString)*),
      "metadata" -> metadata
    )

/** What a runner observed. A scenario passes when the observed outcome equals the expected one. `Invalid` means the
  * scenario doesn't decode against the event model it runs with, and `InvalidModel` that the event model itself breaks
  * rules, so neither says anything about the behaviour.
  */
enum Result:
  case Passed
  case Failed(expected: Outcome, actual: Outcome)
  case Invalid(reason: String)
  case InvalidModel(violations: NonEmptyList[grimm.EventModel.Violation])
