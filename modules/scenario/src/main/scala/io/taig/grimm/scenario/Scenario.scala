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
  final case class Command(
      command: String,
      title: String,
      history: List[Given],
      when: When,
      expected: Outcome.Decided
  ) extends Scenario:
    override def element: String = s"command:$command"

  object Command:
    val schema: otter.Json.Record[Scenario.Command] =
      (field("command", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("when", When.schema) :*
        field("then", Outcome.Decided.schema)).to[Scenario.Command]

  /** A scenario of the event type its one stored event names: the data stored at an older version, or the current one,
    * and the current version's data it decodes to, through the version's reader and every upcaster after it.
    */
  final case class Decode(title: String, stored: Given, expected: Outcome.Decoded) extends Scenario:
    override def element: String = s"eventType:${stored.eventType}"

  object Decode:
    val schema: otter.Json.Record[Scenario.Decode] =
      (field("title", string) :* field("given", Given.schema) :* field("then", Outcome.Decoded.schema))
        .to[Scenario.Decode]

  /** A scenario of the read model named `readModel`: the events before it, and, once they are folded in, the state its
    * row for a key holds or the rows one of its lookups finds.
    */
  final case class Read(readModel: String, title: String, history: List[Given], expected: Outcome.Read)
      extends Scenario:
    override def element: String = s"readModel:$readModel"

  object Read:
    val schema: otter.Json.Record[Scenario.Read] =
      (field("readModel", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("then", Outcome.Read.schema)).to[Scenario.Read]

  // Before `schema`, which reads it while the object initializes
  private val kind = JsonDiscriminator.Merged("kind")

  /** Every scenario kind, flat and tagged with its `kind`: `{"kind": "command", "command": "Borrow", …}`. The schema
    * knows no event model, so it accepts any names: [[decoder]] is what reads a scenario back against one.
    */
  val schema: otter.Json.Union[Scenario] =
    (branch.merged("command", Command.schema, kind) :+
      branch.merged("decode", Decode.schema, kind) :+
      branch.merged("read", Read.schema, kind)).to[Scenario]

  /** Reads a scenario written by [[schema]] and refuses it as a decoding failure unless every name it holds resolves in
    * `model`.
    */
  def decoder(model: grimm.EventModel[?, ?, ?, ?, ?, ?]): io.circe.Decoder[Scenario] =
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

/** The outcome of a scenario, expected or observed: what a command was decided as, what stored data decoded to, or what
  * a read model's row or lookup holds. Event ids, times recorded and positions are not part of it, so comparing two
  * outcomes ignores them.
  */
sealed trait Outcome:
  /** The outcome as one JSON document, for a reader comparing an expected and an actual outcome. */
  def toJson: Json = this match
    case decided: Outcome.Decided => JsonCirce.encoder(Outcome.Decided.schema)(decided)
    case Outcome.Decoded(data)    => data
    case read: Outcome.Read       => JsonCirce.encoder(Outcome.Read.schema)(read)

object Outcome:
  /** What a command was decided as. */
  sealed trait Decided extends Outcome

  final case class Accepted(events: List[Outcome.Event], reply: Json) extends Decided

  final case class Rejected(rejection: String, data: Option[Json]) extends Decided

  /** The current version's data that stored data decoded to. */
  final case class Decoded(data: Json) extends Outcome

  object Decoded:
    /** The data itself: `"then": {"shelf": "front", "capacity": 12}`. */
    val schema: otter.Json.Dynamic[Outcome.Decoded] = payload.to[Outcome.Decoded]

    private given Convert[Json, Outcome.Decoded]:
      override def to(data: Json): Outcome.Decoded = Outcome.Decoded(data)
      override def from(decoded: Outcome.Decoded): Json = decoded.data

  /** What a read model holds. */
  sealed trait Read extends Outcome

  /** The state of a read model's row for `key`, one printed value per tag type its projection is kept by (none for a
    * global projection): the projection's initial state if no event was folded into it.
    */
  final case class Fetched(key: List[String], state: Json) extends Read

  object Fetched:
    val schema: otter.Json.Record[Outcome.Fetched] =
      (field("key", collection.list(string)) :* field("state", payload)).to[Outcome.Fetched]

  /** The states of the rows the read model's lookup named `lookup` finds with `arguments`, one per filter: at most one
    * for a `single` lookup, and those of every page, one after another, for a `paged` one. In order if the lookup
    * orders its rows, and a set if it doesn't.
    */
  final case class Found(lookup: String, arguments: List[Json], states: List[Json]) extends Read:
    /** This outcome with its states in an order that only depends on what they are, so two sets of rows compare equal
      * however each was ordered.
      */
    def unordered: Found = copy(states = states.sortBy(_.printWith(io.circe.Printer.noSpacesSortKeys)))

  object Found:
    val schema: otter.Json.Record[Outcome.Found] =
      (field("lookup", string) :*
        field("arguments", collection.list(payload)) :*
        field("states", collection.list(payload))).to[Outcome.Found]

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

  object Read:
    /** Flat and tagged: `{"outcome": "fetched", "key": […], "state": …}` or `{"outcome": "found", …}`. */
    val schema: otter.Json.Union[Outcome.Read] =
      (branch.merged("fetched", Fetched.schema, tag) :+ branch.merged("found", Found.schema, tag)).to[Outcome.Read]

  object Decided:
    /** Flat and tagged: `{"outcome": "accepted", "events": […], "reply": …}` or `{"outcome": "rejected", …}`. */
    val schema: otter.Json.Union[Outcome.Decided] =
      (branch.merged("accepted", accepted, tag) :+ branch.merged("rejected", rejected, tag)).to[Outcome.Decided]

/** What a runner observed. A scenario passes when the observed outcome equals the expected one. `Invalid` means the
  * scenario doesn't decode against the event model it runs with, and `InvalidModel` that the event model itself breaks
  * rules, so neither says anything about the behaviour.
  */
enum Result:
  case Passed
  case Failed(expected: Outcome, actual: Outcome)
  case Invalid(reason: String)
  case InvalidModel(violations: NonEmptyList[grimm.EventModel.Violation])
