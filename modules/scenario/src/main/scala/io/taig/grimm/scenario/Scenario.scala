package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm
import io.taig.grimm.scenario.json.*
import io.taig.otter
import io.taig.otter.Convert
import io.taig.otter.JsonCirce
import io.taig.otter.JsonDiscriminator

import java.time.Instant
import java.util.UUID
import scala.collection.immutable.SortedMap

/** One example of the domain's behaviour, written as data and tied to exactly one element of the event model: given
  * these events, when this happens, then this is the outcome.
  *
  * Payloads are held as JSON, the same documents a backend moves, under a typed builder that checks them against the
  * declarations at compile time. Elements and event types are held by name, so a scenario is plain data that survives a
  * JSON round trip through [[Scenario.schema]] and is read back against an event model by [[Scenario.decoder]]. Tags
  * are never written by hand: they are derived from the data when the scenario runs.
  */
sealed trait Scenario:
  def title: String

  /** The id of the element of the event model the scenario is tied to, such as `command:RegisterForSession`. */
  def element: String

object Scenario:
  /** A scenario of the command named `command`: the events before it, the input it is executed with, and whether it is
    * accepted or rejected.
    */
  final case class Command(command: String, title: String, history: List[Given], when: When, expected: Outcome)
      extends Scenario:
    override def element: String = s"command:$command"

  object Command:
    val schema: otter.Json.Record[Scenario.Command] =
      (field("command", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("when", When.schema) :*
        field("then", Outcome.schema)).to[Scenario.Command]

  /** Every scenario kind, flat and tagged with its `kind`: `{"kind": "command", "command": "Borrow", …}`. The schema
    * knows no event model, so it accepts any names: [[decoder]] is what reads a scenario back against one.
    */
  val schema: otter.Json.Union[Scenario] =
    otter.Json.Union
      .Schema(otter.Union.Root(otter.Reference.now(kind("command", Command.schema))))
      .to[Scenario]

  private def kind[A](name: String, schema: otter.Json.Record[A]) =
    branch.merged(name, schema, JsonDiscriminator.Merged("kind"))

  // The one kind so far, as a union of a lone branch. The next kind joins it with `:+`, and a scenario's JSON stays as
  // it is.
  private given Convert[Scenario.Command, Scenario]:
    override def to(command: Scenario.Command): Scenario = command
    override def from(scenario: Scenario): Scenario.Command = scenario match
      case command: Scenario.Command => command

  /** Reads a scenario written by [[schema]] and refuses it as a decoding failure unless every name it holds resolves in
    * `model`.
    */
  def decoder(model: grimm.EventModel[?, ?, ?, ?]): io.circe.Decoder[Scenario] =
    JsonCirce.decoder(schema).emap(scenario => Resolve(model, scenario).map(_ => scenario))

/** An event of a scenario's history, at the version its data is written in. Its id and time recorded are pinned, so
  * nothing in a scenario is random.
  */
final case class Given(eventType: String, version: Int, data: Json, metadata: Json, id: UUID, recorded: Instant)

object Given:
  val schema: otter.Json.Record[Given] =
    (field("type", string) :*
      field("version", int) :*
      field("data", payload) :*
      field("metadata", payload) :*
      field("id", uuid) :*
      field("recorded", instant)).to[Given]

/** What a command is executed with: its input, the caller's metadata and every supplied value, pinned by name. */
final case class When(input: Json, metadata: Json, supplied: SortedMap[String, Json])

object When:
  val schema: otter.Json.Record[When] =
    (field("input", payload) :* field("metadata", payload) :* field("supplied", dictionary.map(payload))).to[When]

/** The outcome of a command, expected or observed. Event ids, times recorded and positions are not part of it, so
  * comparing two outcomes ignores them.
  */
enum Outcome:
  case Accepted(events: List[Outcome.Event], reply: Json)
  case Rejected(rejection: String, data: Option[Json])

  /** The outcome as one JSON document, for a reader comparing an expected and an actual outcome. */
  def toJson: Json = JsonCirce.encoder(Outcome.schema)(this)

object Outcome:
  /** An emitted event, with the tags derived from its data and the metadata it was stamped with. */
  final case class Event(eventType: String, data: Json, tags: List[String], metadata: Json)

  object Event:
    val schema: otter.Json.Record[Outcome.Event] =
      (field("type", string) :*
        field("data", payload) :*
        field("tags", collection.list(string)) :*
        field("metadata", payload)).to[Outcome.Event]

  private val accepted: otter.Json.Record[Outcome.Accepted] =
    (field("events", collection.list(Event.schema)) :* field("reply", payload)).to[Outcome.Accepted]

  /** A rejection without data has no `data` key, so one whose data is JSON `null` survives the round trip. */
  private val rejected: otter.Json.Record[Outcome.Rejected] =
    (field("rejection", string) :* field("data", payload).optional(otter.Field.Presence.Omitted)).to[Outcome.Rejected]

  // Before `schema`, which reads it while the object initializes
  private val tag = JsonDiscriminator.Merged("outcome")

  /** Flat and tagged: `{"outcome": "accepted", "events": […], "reply": …}` or `{"outcome": "rejected", …}`. */
  val schema: otter.Json.Union[Outcome] =
    (branch.merged("accepted", accepted, tag) :+ branch.merged("rejected", rejected, tag)).to[Outcome]

/** What a runner observed. A scenario passes when the observed outcome equals the expected one. `Invalid` means the
  * scenario doesn't decode against the event model it runs with, and `InvalidModel` that the event model itself breaks
  * rules, so neither says anything about the behaviour.
  */
enum Result:
  case Passed
  case Failed(expected: Outcome, actual: Outcome)
  case Invalid(reason: String)
  case InvalidModel(violations: NonEmptyList[grimm.EventModel.Violation])
