package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm
import io.taig.grimm.NormalForm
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
  /** What the Pure runner runs: every scenario but one that reads, as it keeps no rows. */
  type ForPure = Scenario.Command | Scenario.Decode | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp

  /** What the Store runner runs: every scenario but one that only decodes. */
  type ForStore = Scenario.Command | Scenario.Read | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp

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
    override val element: String = s"command:$command"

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
    override val element: String = s"eventType:${stored.eventType}"

  object Decode:
    val schema: otter.Json.Record[Scenario.Decode] =
      (field("title", string) :* field("given", Given.schema) :* field("then", Outcome.Decoded.schema))
        .to[Scenario.Decode]

  /** A scenario of the read model named `readModel`: the events before it, and, once they are folded in, the state its
    * row for a key holds, the rows one of its lookups finds, or how many it matches, in all or by each element.
    */
  final case class Read(readModel: String, title: String, history: List[Given], expected: Outcome.Read)
      extends Scenario:
    override val element: String = s"readModel:$readModel"

  object Read:
    val schema: otter.Json.Record[Scenario.Read] =
      (field("readModel", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("then", Outcome.Read.schema)).to[Scenario.Read]

  /** A scenario of the automation named `automation`: the events before the one that triggers it, that event, the
    * values the command it issues is supplied and the port table that answers the port it calls, and what one step of
    * the automation leads to, with the request it made of its port.
    */
  final case class Reaction(
      automation: String,
      title: String,
      history: List[Given],
      when: Trigger,
      expected: Outcome.Reacted
  ) extends Scenario:
    override val element: String = s"automation:$automation"

  object Reaction:
    val schema: otter.Json.Record[Scenario.Reaction] =
      (field("automation", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("when", Trigger.schema) :*
        field("then", Outcome.Reacted.schema)).to[Scenario.Reaction]

  /** A scenario of the job named `job`: the events before it, the row it takes and when, the port table that answers
    * the port it calls, and what an attempt at the row leads to, with the request it made of its port. Every attempt is
    * alike, the first one and the last, so a scenario doesn't say which one it is.
    */
  final case class Attempt(
      job: String,
      title: String,
      history: List[Given],
      when: Pick,
      portTable: List[Answer],
      expected: Outcome.Reacted
  ) extends Scenario:
    override val element: String = s"job:$job"

  object Attempt:
    val schema: otter.Json.Record[Scenario.Attempt] =
      (field("job", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("when", Pick.schema) :*
        field("portTable", collection.list(Answer.schema)) :*
        field("then", Outcome.Reacted.schema)).to[Scenario.Attempt]

  /** A scenario of the job named `job` whose last attempt at a row failed: the events before it, the row it takes and
    * when, and what the command it gives the row up with leads to. It calls no port, so there is no port table.
    */
  final case class GivingUp(
      job: String,
      title: String,
      history: List[Given],
      when: Pick,
      expected: Outcome.Reacted
  ) extends Scenario:
    override val element: String = s"job:$job"

  object GivingUp:
    val schema: otter.Json.Record[Scenario.GivingUp] =
      (field("job", string) :*
        field("title", string) :*
        field("given", collection.list(Given.schema)) :*
        field("when", Pick.schema) :*
        field("then", Outcome.Reacted.schema)).to[Scenario.GivingUp]

  // Before `schema`, which reads it while the object initializes
  private val kind = JsonDiscriminator.Merged("kind")

  /** Every scenario kind, flat and tagged with its `kind`: `{"kind": "command", "command": "Borrow", …}`. The schema
    * knows no event model, so it accepts any names: [[decoder]] is what reads a scenario back against one.
    */
  val schema: otter.Json.Union[Scenario] =
    (branch.merged("command", Command.schema, kind) :+
      branch.merged("decode", Decode.schema, kind) :+
      branch.merged("read", Read.schema, kind) :+
      branch.merged("reaction", Reaction.schema, kind) :+
      branch.merged("attempt", Attempt.schema, kind) :+
      branch.merged("givingUp", GivingUp.schema, kind)).to[Scenario]

  /** Reads a scenario written by [[schema]] and refuses it as a decoding failure unless every name it holds resolves in
    * `model`.
    */
  def decoder(model: grimm.EventModel[?, ?, ?, ?, ?, ?, ?, ?]): io.circe.Decoder[Scenario] =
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

/** What triggers an automation in a scenario: the `event`, appended after the scenario's history, every value the
  * command it issues is supplied, pinned by name, and the port table: what answers the port it calls, each request it
  * may make with the response to answer it with.
  */
final case class Trigger(event: Given, supplied: SortedMap[String, Json], portTable: List[Answer])

object Trigger:
  val schema: otter.Json.Record[Trigger] =
    (field("event", Given.schema) :*
      field("supplied", dictionary.map(payload)) :*
      field("portTable", collection.list(Answer.schema))).to[Trigger]

/** When a job takes a row in a scenario: at the time `at`, the row with the `key`, one printed value per tag type that
  * the projection of its read model is kept by, as the job's lookup finds it then. It is idle if the lookup doesn't.
  * Every value that the command it issues is `supplied` is pinned by name.
  */
final case class Pick(key: List[String], at: Instant, supplied: SortedMap[String, Json])

object Pick:
  val schema: otter.Json.Record[Pick] =
    (field("key", collection.list(string)) :*
      field("at", instant) :*
      field("supplied", dictionary.map(payload))).to[Pick]

/** A row of a scenario's port table: the port answers `request` with `response`. A request that the automation or job
  * makes is looked up by comparing it with each row's as JSON.
  */
final case class Answer(request: Json, response: Json)

object Answer:
  val schema: otter.Json.Record[Answer] = (field("request", payload) :* field("response", payload)).to[Answer]

/** The outcome of a scenario, expected or observed: what a command was decided as, what stored data decoded to, what a
  * read model's row or lookup holds, or what a step of an automation or a job led to. Event ids, times recorded and
  * positions are not part of it, so comparing two outcomes ignores them.
  */
sealed trait Outcome:
  /** The outcome as one JSON document, for a reader comparing an expected and an actual outcome. */
  def toJson: Json = this match
    case decided: Outcome.Decided => JsonCirce.encoder(Outcome.Decided.schema)(decided)
    case Outcome.Decoded(data)    => data
    case read: Outcome.Read       => JsonCirce.encoder(Outcome.Read.schema)(read)
    case reacted: Outcome.Reacted => JsonCirce.encoder(Outcome.Reacted.schema)(reacted)

  /** This outcome with the events and states in it in the [[NormalForm]] a store keeps them in. JSON tells `-0.0` from
    * `0.0`, so the event a command emitted would differ from the one a store answers with.
    */
  private[scenario] def kept: Outcome = this match
    case Outcome.Accepted(events, reply)               => Outcome.Accepted(events.map(_.kept), reply)
    case Outcome.Issued(request, events)               => Outcome.Issued(request, events.map(_.kept))
    case Outcome.Decoded(data)                         => Outcome.Decoded(NormalForm(data))
    case Outcome.Fetched(key, state)                   => Outcome.Fetched(key, NormalForm(state))
    case Outcome.Found(lookup, arguments, states)      => Outcome.Found(lookup, arguments, states.map(NormalForm(_)))
    case Outcome.CountedPer(lookup, arguments, counts) => Outcome.CountedPer(lookup, arguments, counts.map(_.kept))
    case _: Outcome.Counted | _: Outcome.Rejected | _: Outcome.Reacted => this

object Outcome:
  /** What a command was decided as. */
  sealed trait Decided extends Outcome

  final case class Accepted(events: List[Outcome.Event], reply: Json) extends Decided

  /** Rejected with `rejection`, carrying `data` if its declaration has a schema. */
  final case class Rejected(rejection: String, data: Option[Json]) extends Decided

  /** What one step of an automation led to, for the event that triggered it, or of a job, for the row it took. Each
    * outcome after a call to its port holds the `request` it made, as JSON: none if it calls no port or skipped the
    * event or the row before the call.
    */
  sealed trait Reacted extends Outcome

  /** Its command was issued and accepted with `events`, possibly none. */
  final case class Issued(request: Option[Json], events: List[Outcome.Event]) extends Reacted

  /** Its command was issued and rejected with `rejection`, which the automation or job drops. */
  final case class Dropped(request: Option[Json], rejection: String, data: Option[Json]) extends Reacted

  /** Its command was issued and rejected with `rejection`, which the automation or job doesn't drop, so the event or
    * the row fails.
    */
  final case class Undropped(request: Option[Json], rejection: String, data: Option[Json]) extends Reacted

  /** The automation called its port with `request`, and issues no command. A job always does. */
  final case class Called(request: Json) extends Reacted

  /** Its port was called with `request`, which the port table doesn't answer, so the event or the row fails, as it does
    * when a port's handler raises an error.
    */
  final case class Unanswered(request: Json) extends Reacted

  /** No request was built for its port, or no input for its command, from the event or row and its state, so it called
    * and issued nothing more.
    */
  final case class Skipped(request: Option[Json]) extends Reacted

  /** The event doesn't trigger the automation, or the job has no row for the key that is due. */
  case object Idle extends Reacted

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
    * orders its rows, and a set if it doesn't. The argument of a filter that can be left out is `{"value": …}`, or
    * `null` if it is.
    */
  final case class Found(lookup: String, arguments: List[Json], states: List[Json]) extends Read:
    /** This outcome with its states in an order that only depends on what they are, so two sets of rows compare equal
      * however each was ordered. States are ordered by their shortest [[NormalForm]], so that how a number is written
      * doesn't move them.
      */
    def unordered: Found = copy(states = states.sortBy(NormalForm.shortest(_).noSpaces))

  object Found:
    val schema: otter.Json.Record[Outcome.Found] =
      (field("lookup", string) :*
        field("arguments", collection.list(payload)) :*
        field("states", collection.list(payload))).to[Outcome.Found]

  /** How many rows the read model's lookup named `lookup` matches with `arguments`, one per filter, whatever it answers
    * with. A `single` lookup may match more than one, although finding them is a defect. The arguments are written as
    * those of [[Found]] are.
    */
  final case class Counted(lookup: String, arguments: List[Json], count: Long) extends Read

  object Counted:
    val schema: otter.Json.Record[Outcome.Counted] =
      (field("lookup", string) :* field("arguments", collection.list(payload)) :* field("count", long))
        .to[Outcome.Counted]

  /** What the read model's lookup named `lookup`, which counts its rows, answers with for `arguments`, one per filter:
    * how many of the rows it matches hold each element, in no particular order. An element that none of them holds is
    * missing. The arguments are written as those of [[Found]] are.
    */
  final case class CountedPer(lookup: String, arguments: List[Json], counts: List[Outcome.Count]) extends Read:
    /** This outcome with its counts in an order that only depends on their elements, as [[Found.unordered]]. */
    def unordered: CountedPer =
      copy(counts = counts.sortBy(count => NormalForm.shortest(count.element).noSpaces))

  object CountedPer:
    val schema: otter.Json.Record[Outcome.CountedPer] =
      (field("lookup", string) :*
        field("arguments", collection.list(payload)) :*
        field("counts", collection.list(Count.schema))).to[Outcome.CountedPer]

  /** How many rows hold `element`, and the `highest` value among them, none if none of them has one or if the lookup
    * doesn't ask for it.
    */
  final case class Count(element: Json, count: Long, highest: Option[Json]):
    /** This count with its values in the [[NormalForm]] a store keeps them in. */
    private[scenario] def kept: Count = copy(element = NormalForm(element), highest = highest.map(NormalForm(_)))

  object Count:
    val schema: otter.Json.Record[Outcome.Count] =
      (field("element", payload) :*
        field("count", long) :*
        field("highest", payload).optional(otter.Field.Presence.Omitted)).to[Outcome.Count]

  /** An emitted event, with the tags derived from its data and the metadata it was stamped with. */
  final case class Event(eventType: String, data: Json, tags: List[String], metadata: Json):
    /** This event with its data and metadata in the [[NormalForm]] a store keeps them in. */
    private[scenario] def kept: Event = copy(data = NormalForm(data), metadata = NormalForm(metadata))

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
    /** Flat and tagged: `{"outcome": "fetched", "key": […], "state": …}`, `{"outcome": "found", …}`, `{"outcome":
      * "counted", …}` or `{"outcome": "countedPer", …}`.
      */
    val schema: otter.Json.Union[Outcome.Read] =
      (branch.merged("fetched", Fetched.schema, tag) :+
        branch.merged("found", Found.schema, tag) :+
        branch.merged("counted", Counted.schema, tag) :+
        branch.merged("countedPer", CountedPer.schema, tag)).to[Outcome.Read]

  /** The request a step made of its port, omitted if it made none. */
  private val requested = field("request", payload).optional(otter.Field.Presence.Omitted)

  private val issued: otter.Json.Record[Outcome.Issued] =
    (requested :* field("events", collection.list(Event.schema))).to[Outcome.Issued]

  /** A rejection without data has no `data` key, as [[rejected]]. */
  private val dropped: otter.Json.Record[Outcome.Dropped] =
    (requested :* field("rejection", string) :* field("data", payload).optional(otter.Field.Presence.Omitted))
      .to[Outcome.Dropped]

  private val undropped: otter.Json.Record[Outcome.Undropped] =
    (requested :* field("rejection", string) :* field("data", payload).optional(otter.Field.Presence.Omitted))
      .to[Outcome.Undropped]

  private val called: otter.Json.Record[Outcome.Called] =
    field("request", payload).toRecord.to[Outcome.Called]

  private val unanswered: otter.Json.Record[Outcome.Unanswered] =
    field("request", payload).toRecord.to[Outcome.Unanswered]

  private val skipped: otter.Json.Record[Outcome.Skipped] = requested.toRecord.to[Outcome.Skipped]

  private given Convert[Unit, Outcome.Idle.type]:
    override def to(unit: Unit): Outcome.Idle.type = Outcome.Idle
    override def from(idle: Outcome.Idle.type): Unit = ()

  object Reacted:
    /** Flat and tagged, with the request the step made of its port first, if it made one: `{"outcome": "issued",
      * "request": …, "events": […]}`, `{"outcome": "dropped", "rejection": …}`, `{"outcome": "undropped", …}`,
      * `{"outcome": "called", "request": …}`, `{"outcome": "unanswered", "request": …}`, `{"outcome": "skipped"}` or
      * `{"outcome": "idle"}`. In the order the outcomes are declared.
      */
    val schema: otter.Json.Union[Outcome.Reacted] =
      (branch.merged("issued", issued, tag) :+
        branch.merged("dropped", dropped, tag) :+
        branch.merged("undropped", undropped, tag) :+
        branch.merged("called", called, tag) :+
        branch.merged("unanswered", unanswered, tag) :+
        branch.merged("skipped", skipped, tag) :+
        branch.merged("idle", RNil.to[Outcome.Idle.type], tag)).to[Outcome.Reacted]

  object Decided:
    /** Flat and tagged: `{"outcome": "accepted", "events": […], "reply": …}` or `{"outcome": "rejected", …}`. */
    val schema: otter.Json.Union[Outcome.Decided] =
      (branch.merged("accepted", accepted, tag) :+ branch.merged("rejected", rejected, tag)).to[Outcome.Decided]

/** What a runner observed. A scenario passes when the observed outcome equals the expected one. `Invalid` means the
  * scenario doesn't decode against the event model it runs with, and `InvalidModel` that the event model itself breaks
  * rules, so neither says anything about the behavior. `Unreactable` means the scenario's automation or job threw at
  * its trigger or its row, which no outcome can expect.
  */
enum Result:
  case Passed
  case Failed(expected: Outcome, actual: Outcome)
  case Invalid(reason: String)
  case InvalidModel(violations: NonEmptyList[grimm.EventModel.Violation])

  /** The automation or job `name` threw at the scenario's trigger or row, an `exception`: the class of what it threw,
    * as a runner records it, never its message.
    */
  case Unreactable(name: String, exception: String)

object Result:
  /** What a runner that observed `actual` answers with for a scenario that expects `expected`, comparing both as a
    * store keeps them, so that every runner judges alike.
    */
  private[scenario] def compare(expected: Outcome, actual: Outcome): Result =
    val (keptExpected, keptActual) = (expected.kept, actual.kept)
    if keptActual == keptExpected then Result.Passed else Result.Failed(keptExpected, keptActual)

  /** What a runner observes when the automation or job of a scenario threw: the class of what it threw, as a runner
    * records it.
    */
  def unreactable(unreactable: grimm.Unreactable): Result =
    Result.Unreactable(unreactable.name, unreactable.cause.getClass.getName)
