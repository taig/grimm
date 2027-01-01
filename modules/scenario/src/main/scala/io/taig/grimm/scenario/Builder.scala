package io.taig.grimm.scenario

import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Constraint
import io.taig.grimm.Delivery
import io.taig.grimm.Emitted
import io.taig.grimm.EventType
import io.taig.grimm.Held
import io.taig.grimm.Job
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Port
import io.taig.grimm.ReadModel
import io.taig.grimm.Rejected

import java.time.Instant
import java.util.UUID
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.targetName
import scala.collection.immutable.SortedMap
import scala.compiletime.constValue
import scala.compiletime.error

/** Starts a scenario of `command`, titled uniquely among the scenarios of that command. A scenario holds the command's
  * input and its reply as JSON, so the command is given the schemas of both.
  */
def scenario[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
    command: Command.WithSchemas[N, I, Rep, S, E, Rej, Sup, M],
    title: String
): CommandScenario.Setup[N, I, Rep, S, E, Rej, Sup, M] = CommandScenario.Setup(command, title, history = Nil)

/** Fails to compile: `command` isn't given the schemas of its input and its reply. */
inline def scenario[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
    command: Command[N, I, Rep, S, E, Rej, Sup, M],
    title: String
): CommandScenario.Setup[N, I, Rep, S, E, Rej, Sup, M] = error(
  "The command " + constValue[N] + " has no scenarios until it is given the schemas of its input and its reply, " +
    "which end its declaration: .schemas(input = …, reply = …)"
)

/** Starts a scenario of `eventType`, titled uniquely among the scenarios of that event type. */
def scenario[A](eventType: EventType[?, A, ?], title: String): DecodeScenario.Setup[A] =
  DecodeScenario.Setup(eventType, title)

/** Starts a scenario of `readModel`, titled uniquely among the scenarios of that read model. */
def scenario[N <: String, S, K, D <: Delivery, M](
    readModel: ReadModel[N, S, K, D, M],
    title: String
): ReadScenario.Setup[N, S, K, D, M] = ReadScenario.Setup(readModel, title, history = Nil)

/** Starts a scenario of `automation`, titled uniquely among the scenarios of that automation. */
def scenario[N <: String, T <: String, A, S, P <: Tuple, I, E <: String, Sup <: AnyNamedTuple, M](
    automation: Automation[N, T, A, S, P, I, E, Sup, M],
    title: String
): ReactionScenario.Setup[N, T, A, S, P, I, E, Sup, M] = ReactionScenario.Setup(automation, title, history = Nil)

/** Starts a scenario of `job`, titled uniquely among the scenarios of that job. */
def scenario[
    N <: String,
    K,
    S,
    P <: Tuple,
    E <: String,
    Sup <: AnyNamedTuple,
    L <: String,
    LS <: AnyNamedTuple,
    M
](
    job: Job[N, K, S, P, E, Sup, L, LS, M],
    title: String
): JobScenario.Setup[K, S, P, E, Sup, L, LS, M] = JobScenario.Setup(job, title, history = Nil)

/** An event as a scenario stores it: its event type's name, the version its data is written in, and the data. */
final private case class Past(eventType: String, version: Int, data: io.circe.Json)

/** The `index`th event a scenario is given, stamped with `metadata`, with an id and a time recorded that only depend on
  * its place.
  */
private def past(event: Past, metadata: io.circe.Json, index: Int): Given =
  Given(
    eventType = event.eventType,
    version = event.version,
    data = event.data,
    metadata = metadata,
    id = new UUID(0, index.toLong + 1),
    recorded = Instant.EPOCH.plusSeconds(index.toLong)
  )

/** `events` in the store `after` that many others, written in the current version of their event types and stamped with
  * `metadata`.
  */
private def stamped[M](
    events: Seq[Emitted[String]],
    schema: Metadata[M],
    metadata: M,
    after: Int
): List[Given] =
  val encodedMetadata = Encode(schema.schema, metadata)
  events.toList.zipWithIndex.map: (event, index) =>
    past(Past(event.eventType.name, event.eventType.version, Encode.data(event)), encodedMetadata, after + index)

/** The typed builder of a command scenario. Every payload is checked against the command's declaration at compile time
  * and written as JSON on the way into the scenario.
  */
object CommandScenario:
  final class Setup[
      N <: String,
      I,
      Rep,
      S,
      E <: String,
      Rej <: Rejected[String],
      Sup <: AnyNamedTuple,
      M
  ] private[scenario] (
      command: Command.WithSchemas[N, I, Rep, S, E, Rej, Sup, M],
      title: String,
      history: List[Past]
  ):
    /** The events in the store before the command is executed, in order, written in the current version of their event
      * types. They are stamped with the metadata of `when`.
      */
    def givenEvents(events: Emitted[String]*): Setup[N, I, Rep, S, E, Rej, Sup, M] =
      Setup(
        command,
        title,
        history ++ events.map(event => Past(event.eventType.name, event.eventType.version, Encode.data(event)))
      )

    /** An event in the store before the command is executed, after the ones given so far: `data` of `eventType`, stored
      * at `version` as a release before the current one wrote it, and stamped with the metadata of `when`.
      */
    def givenStored(
        eventType: EventType[?, ?, ?],
        version: Int,
        data: io.circe.Json
    ): Setup[N, I, Rep, S, E, Rej, Sup, M] =
      Setup(command, title, history :+ Past(eventType.name, version, data))

    /** Executes the command with `input`, the caller's `metadata` and the pinned `supplied` values. */
    def when(input: I, metadata: M, supplied: Sup): Expectation[N, I, Rep, S, E, Rej, Sup, M] =
      val encodedMetadata = Encode(command.metadata.schema, metadata)
      Expectation(
        command,
        title,
        history.zipWithIndex.map((event, index) => past(event, encodedMetadata, index)),
        When(
          input = Encode(command.input, input),
          metadata = encodedMetadata,
          supplied = Encode.supplied(command.supplies, supplied)
        ),
        encodedMetadata
      )

    /** Executes a command that is supplied nothing. */
    def when(input: I, metadata: M)(using empty: NamedTuple.Empty =:= Sup): Expectation[N, I, Rep, S, E, Rej, Sup, M] =
      when(input, metadata, empty(NamedTuple.Empty))

  final class Expectation[
      N <: String,
      I,
      Rep,
      S,
      E <: String,
      Rej <: Rejected[String],
      Sup <: AnyNamedTuple,
      M
  ] private[scenario] (
      command: Command.WithSchemas[N, I, Rep, S, E, Rej, Sup, M],
      title: String,
      history: List[Given],
      when: When,
      metadata: io.circe.Json
  ):
    /** The command is accepted with exactly `events`, in order, and `reply`. */
    def thenAccepted(events: List[Emitted[E]], reply: Rep): Scenario.Command =
      outcome(Outcome.Accepted(events.map(Encode.event(_, metadata)), Encode(command.reply, reply)))

    /** The command is accepted with exactly `events`, in order, and replies with `Unit`. */
    def thenAccepted(events: List[Emitted[E]])(using unit: Unit =:= Rep): Scenario.Command =
      thenAccepted(events, unit(()))

    /** The command is rejected with `rejection`, which it lists. */
    def thenRejected(rejection: Rej): Scenario.Command = outcome(Encode.rejection(rejection))

    /** The command is rejected by `constraint`, which guards an event it emits: because `holder` holds `value` already,
      * or because releasing `holder` would leave `value` without one. The event model the scenario runs with has to
      * register the constraint.
      */
    def thenRejected[X, H, C <: Tuple, R <: String](constraint: Constraint[?, X, H, C, R, ?])(
        value: Constraint.Value[X],
        holder: H
    )(using Constraint.Guards[C, E]): Scenario.Command =
      outcome(Encode.rejection(constraint.rejection(Held(value, holder))))

    /** The command is rejected by `constraint`, whose value is the one value of a bare tag type, held by `holder`. */
    @targetName("thenRejectedBare")
    def thenRejected[X, H, C <: Tuple, R <: String](constraint: Constraint[?, X, H, C, R, ?])(holder: H)(using
        guards: Constraint.Guards[C, E],
        bare: Constraint.Value[X] =:= Unit
    ): Scenario.Command =
      thenRejected(constraint)(bare.flip(()), holder)

    private def outcome(expected: Outcome.Decided): Scenario.Command =
      Scenario.Command(command.name, title, history, when, expected)

/** The typed builder of a decode scenario. The current value is checked against the event type at compile time; the
  * stored data is JSON, since its version may have no type left in the code but its reader.
  */
object DecodeScenario:
  final class Setup[A] private[scenario] (eventType: EventType[?, A, ?], title: String):
    /** `data` stored at `version` with `metadata`, as the release that wrote it did. */
    def givenStored[M](version: Int, data: io.circe.Json, metadata: M)(using schema: Metadata[M]): Expectation[A] =
      Expectation(eventType, title, past(Past(eventType.name, version, data), Encode(schema.schema, metadata), 0))

  final class Expectation[A] private[scenario] (eventType: EventType[?, A, ?], title: String, stored: Given):
    /** The stored data decodes to `value`, the current version's data. */
    def thenDecodes(value: A): Scenario.Decode =
      Scenario.Decode(title, stored, Outcome.Decoded(Encode(eventType.schema, value)))

/** The typed builder of a read scenario. The events and the state are checked against the declarations at compile time,
  * the key against the tag type the read model's projection is kept by, and a lookup's arguments against its filters.
  */
object ReadScenario:
  final class Setup[N <: String, S, K, D <: Delivery, M] private[scenario] (
      readModel: ReadModel[N, S, K, D, M],
      title: String,
      history: List[Given]
  ):
    /** The events in the store, after the ones given so far, written in the current version of their event types and
      * stamped with `metadata`.
      */
    def givenEvents(metadata: M)(events: Emitted[String]*)(using schema: Metadata[M]): Setup[N, S, K, D, M] =
      Setup(readModel, title, history ++ stamped(events, schema, metadata, after = history.size))

    /** Fetched by `key`, a value of the tag type its projection is kept by, the row holds `state`. */
    def thenFetched(key: K, state: S): Scenario.Read =
      Scenario.Read(
        readModel.name,
        title,
        history,
        Outcome.Fetched(readModel.projection.printed(key), Encode(readModel.schema, state))
      )

    /** The one row of a read model over a global projection holds `state`. */
    def thenFetched(state: S)(using unit: Unit =:= K): Scenario.Read = thenFetched(unit(()), state)

    /** `lookup` of this read model answers with `found` for `arguments`: the one state of the row a `single` lookup
      * finds, if any, the states of every row a `list` finds, or of every page a `paged` one finds, one after the
      * other. They are in the lookup's order if it orders its rows, and in any order if it doesn't. A `counted` lookup
      * answers with exactly the elements in `found`, and says of each what `found` does.
      */
    def thenFound[A, Q[_]](lookup: Lookup[N, K, S, A, Q])(arguments: A, found: Lookup.Expected[Q, S]): Scenario.Read =
      val written = Encode.arguments(lookup, arguments)
      val expected = lookup.answer.expecting[S, Outcome.Read](found)(
        states => Outcome.Found(lookup.name, written, states.map(Encode(readModel.schema, _))),
        [E, C] =>
          (counting: Lookup.Counting[?, E, C], counts: Map[E, C]) =>
            Outcome.CountedPer(lookup.name, written, Encode.counts(counting, counts))
      )
      Scenario.Read(readModel.name, title, history, expected)

    /** `lookup` of this read model matches `count` rows with `arguments`, whatever it answers with: for a `single`
      * lookup it may be more than one.
      */
    def thenCounted[A, Q[_]](lookup: Lookup[N, K, S, A, Q])(arguments: A, count: Long): Scenario.Read =
      Scenario.Read(
        readModel.name,
        title,
        history,
        Outcome.Counted(lookup.name, Encode.arguments(lookup, arguments), count)
      )

/** What a scenario of one step states about the ports `P` that the automation or job calls. */
object PortScenario:
  /** The requests of the one port of the ports `P` a step calls, and nothing for one that calls none, so that no
    * request can be stated for it.
    */
  type Request[P <: Tuple] = P match
    case Port[?, q, ?] *: EmptyTuple => q
    case EmptyTuple                  => Nothing

  /** The responses of the one port of the ports `P` a step calls, and nothing for one that calls none. */
  type Response[P <: Tuple] = P match
    case Port[?, ?, r] *: EmptyTuple => r
    case EmptyTuple                  => Nothing

/** What a scenario expects its step to lead to, an automation's for an event or a job's for a row, whose command emits
  * the event types named `E`: what the two have in common. What calls a port makes its request before it issues its
  * command, so every outcome after the call states the request, and what calls none states none. `named` is the
  * automation or job, which calls `calls`, if anything, and `Written` the kind of scenario it is written as.
  */
sealed abstract class StepExpectation[P <: Tuple, E <: String, M, Written <: Scenario] private[scenario] (
    named: String,
    calls: Option[Port[?, ?, ?]],
    schema: Metadata[M]
):
  /** Its command is issued and accepted with exactly `events`, in order, stamped with `metadata`: the metadata it is
    * issued with. Compiles only for what calls no port.
    */
  def thenIssued(events: List[Emitted[E]], metadata: M)(using EmptyTuple =:= P): Written =
    outcome(Outcome.Issued(request = None, issued(events, metadata)))

  /** Its port is called with `request`, then its command is issued and accepted with exactly `events`, in order,
    * stamped with `metadata`: the metadata it is issued with.
    */
  def thenIssued(request: PortScenario.Request[P], events: List[Emitted[E]], metadata: M): Written =
    outcome(Outcome.Issued(Some(asked(request)), issued(events, metadata)))

  /** Its command is issued and rejected with `rejection`, which it drops. Compiles only for what calls no port. */
  def thenDropped(rejection: Rejected[String])(using EmptyTuple =:= P): Written =
    outcome(Encode.dropped(request = None, rejection))

  /** Its port is called with `request`, then its command is issued and rejected with `rejection`, which it drops. */
  def thenDropped(request: PortScenario.Request[P], rejection: Rejected[String]): Written =
    outcome(Encode.dropped(Some(asked(request)), rejection))

  /** Its command is issued and rejected with `rejection`, which it doesn't drop, so the event or the row fails.
    * Compiles only for what calls no port.
    */
  def thenUndropped(rejection: Rejected[String])(using EmptyTuple =:= P): Written =
    outcome(Encode.undropped(request = None, rejection))

  /** Its port is called with `request`, then its command is issued and rejected with `rejection`, which it doesn't
    * drop, so the event or the row fails.
    */
  def thenUndropped(request: PortScenario.Request[P], rejection: Rejected[String]): Written =
    outcome(Encode.undropped(Some(asked(request)), rejection))

  /** Nothing happens: the event lacks a bare tag that the automation is narrowed by, or there is no row for the key
    * that the job's lookup finds at the time.
    */
  def thenIdle: Written = outcome(Outcome.Idle)

  private[scenario] def outcome(expected: Outcome.Reacted): Written

  private[scenario] def asked(request: PortScenario.Request[P]): io.circe.Json =
    Encode(port[PortScenario.Request[P], PortScenario.Response[P]].request, request)

  /** A row of the port table, which answers `request` with `response`. */
  private[scenario] def answer(request: PortScenario.Request[P], response: PortScenario.Response[P]): Answer =
    Answer(asked(request), Encode(port[PortScenario.Request[P], PortScenario.Response[P]].response, response))

  private def issued(events: List[Emitted[E]], metadata: M): List[Outcome.Event] =
    val encodedMetadata = Encode(schema.schema, metadata)
    events.map(Encode.event(_, encodedMetadata))

  // A request or a response is only ever given for the port that the type `P` names, the one the step calls
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf", "scalafix:DisableSyntax.throw"))
  private def port[Q, R]: Port[?, Q, R] =
    calls.getOrElse(throw IllegalStateException(s"$named calls no port")).asInstanceOf[Port[?, Q, R]]

/** What a scenario expects a step to lead to that may end before it issues its command: as its port doesn't answer, or
  * as it skips the event or the row.
  */
sealed abstract class SkippingExpectation[P <: Tuple, E <: String, M, Written <: Scenario] private[scenario] (
    named: String,
    calls: Option[Port[?, ?, ?]],
    schema: Metadata[M]
) extends StepExpectation[P, E, M, Written](named, calls, schema):
  /** Its port is called with `request`, which the port table doesn't answer, so the event or the row fails. */
  def thenUnanswered(request: PortScenario.Request[P]): Written = outcome(Outcome.Unanswered(asked(request)))

  /** It builds no request for its port, or no input for the command it issues if it calls none, from the event or row
    * and its state, so it calls and issues nothing.
    */
  def thenSkipped: Written = outcome(Outcome.Skipped(request = None))

  /** Its port is called with `request`, then it builds no input for its command from the event or row, its state and
    * the response, so it issues nothing.
    */
  def thenSkipped(request: PortScenario.Request[P]): Written = outcome(Outcome.Skipped(Some(asked(request))))

/** The typed builder of a reaction scenario. The events, the trigger, the port table, the request made and what the
  * command emits are checked against the declarations at compile time.
  */
object ReactionScenario:
  final class Setup[
      N <: String,
      T <: String,
      A,
      S,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M
  ] private[scenario] (
      automation: Automation[N, T, A, S, P, I, E, Sup, M],
      title: String,
      history: List[Past]
  ):
    /** The events in the store before the one that triggers the automation, in order, written in the current version of
      * their event types. They are stamped with the metadata of `when`.
      */
    def givenEvents(events: Emitted[String]*): Setup[N, T, A, S, P, I, E, Sup, M] =
      Setup(
        automation,
        title,
        history ++ events.map(event => Past(event.eventType.name, event.eventType.version, Encode.data(event)))
      )

    /** `trigger`, an event of a type the automation is triggered by, is appended with `metadata` after the history, and
      * the command the automation issues for it is supplied the pinned `supplied` values.
      */
    def when(trigger: Emitted[T], metadata: M, supplied: Sup): Expectation[N, T, A, S, P, I, E, Sup, M] =
      val encodedMetadata = Encode(automation.metadata.schema, metadata)
      val events = history :+ Past(trigger.eventType.name, trigger.eventType.version, Encode.data(trigger))
      val stamped = events.zipWithIndex.map((event, index) => past(event, encodedMetadata, index))
      Expectation(
        automation,
        title,
        stamped.init,
        Trigger(
          event = stamped.last,
          supplied = Encode.supplied(automation.command.fold(Nil)(_.supplies), supplied),
          portTable = Nil
        )
      )

    /** `trigger` triggers an automation whose command is supplied nothing, or that issues none. */
    def when(trigger: Emitted[T], metadata: M)(using
        empty: NamedTuple.Empty =:= Sup
    ): Expectation[N, T, A, S, P, I, E, Sup, M] = when(trigger, metadata, empty(NamedTuple.Empty))

  /** What a reaction scenario expects, once its port table is complete. */
  final class Expectation[
      N <: String,
      T <: String,
      A,
      S,
      P <: Tuple,
      I,
      E <: String,
      Sup <: AnyNamedTuple,
      M
  ] private[scenario] (
      automation: Automation[N, T, A, S, P, I, E, Sup, M],
      title: String,
      history: List[Given],
      when: Trigger
  ) extends SkippingExpectation[P, E, M, Scenario.Reaction](automation.name, automation.port, automation.metadata):
    /** The port the automation calls answers `request` with `response`: a row of the port table, which answers every
      * request the automation makes that is the same JSON. Compiles only for an automation that calls a port.
      */
    def answering(
        request: PortScenario.Request[P],
        response: PortScenario.Response[P]
    ): Expectation[N, T, A, S, P, I, E, Sup, M] =
      Expectation(automation, title, history, when.copy(portTable = when.portTable :+ answer(request, response)))

    /** The automation calls its port with `request`, and issues no command. */
    def thenCalled(request: PortScenario.Request[P])(using Nothing =:= I): Scenario.Reaction =
      outcome(Outcome.Called(asked(request)))

    override private[scenario] def outcome(expected: Outcome.Reacted): Scenario.Reaction =
      Scenario.Reaction(automation.name, title, history, when, expected)

/** The typed builder of a job's scenarios. The events, the row's key, the port table, the request made and what the two
  * commands emit are checked against the declarations at compile time.
  */
object JobScenario:
  final class Setup[
      K,
      S,
      P <: Tuple,
      E <: String,
      Sup <: AnyNamedTuple,
      L <: String,
      LS <: AnyNamedTuple,
      M
  ] private[scenario] (
      job: Job[?, K, S, P, E, Sup, L, LS, M],
      title: String,
      history: List[Given]
  ):
    /** The events in the store, after the ones given so far, written in the current version of their event types and
      * stamped with `metadata`.
      */
    def givenEvents(metadata: M)(events: Emitted[String]*): Setup[K, S, P, E, Sup, L, LS, M] =
      Setup(job, title, history ++ stamped(events, job.metadata, metadata, after = history.size))

    /** The job makes an attempt at the row for `key`, if its lookup finds it at the time `at`, whichever of its
      * attempts that is, and its command is supplied the pinned `supplied` values.
      */
    def whenAttempted(key: K, at: Instant, supplied: Sup): AttemptExpectation[P, E, M] =
      AttemptExpectation(job, title, history, taking(key, at, Encode.supplied(job.command.supplies, supplied)), Nil)

    /** The job makes an attempt at a row, whose command is supplied nothing. */
    def whenAttempted(key: K, at: Instant)(using
        empty: NamedTuple.Empty =:= Sup
    ): AttemptExpectation[P, E, M] = whenAttempted(key, at, empty(NamedTuple.Empty))

    /** The job's last attempt at the row for `key` failed, so it gives it up, if its lookup still finds it at the time
      * `at`, and its last command is supplied the pinned `supplied` values.
      */
    def whenGivenUp(key: K, at: Instant, supplied: LS): GivingUpExpectation[L, M] =
      GivingUpExpectation(
        job,
        title,
        history,
        taking(key, at, Encode.supplied(job.lastCommand.supplies, supplied))
      )

    /** The job gives a row up, whose last command is supplied nothing. */
    def whenGivenUp(key: K, at: Instant)(using empty: NamedTuple.Empty =:= LS): GivingUpExpectation[L, M] =
      whenGivenUp(key, at, empty(NamedTuple.Empty))

    private def taking(key: K, at: Instant, supplied: SortedMap[String, io.circe.Json]): Taking =
      Taking(job.lookup.readModel.projection.printed(key), at, supplied)

  /** What a scenario of an attempt expects, once its port table is complete. A job always issues a command, so none
    * ends with its call.
    */
  final class AttemptExpectation[P <: Tuple, E <: String, M] private[scenario] (
      job: Job[?, ?, ?, P, E, ?, ?, ?, M],
      title: String,
      history: List[Given],
      when: Taking,
      portTable: List[Answer]
  ) extends SkippingExpectation[P, E, M, Scenario.Attempt](job.name, job.port, job.metadata):
    /** The port the job calls answers `request` with `response`: a row of the port table, which answers every request
      * the job makes that is the same JSON. Compiles only for a job that calls a port.
      */
    def answering(
        request: PortScenario.Request[P],
        response: PortScenario.Response[P]
    ): AttemptExpectation[P, E, M] =
      AttemptExpectation(job, title, history, when, portTable :+ answer(request, response))

    override private[scenario] def outcome(expected: Outcome.Reacted): Scenario.Attempt =
      Scenario.Attempt(job.name, title, history, when, portTable, expected)

  /** What a scenario of giving a row up expects: what the job's last command, which emits the event types named `L`,
    * ends in. The job calls no port for it and can't skip the row, so neither can be stated.
    */
  final class GivingUpExpectation[L <: String, M] private[scenario] (
      job: Job[?, ?, ?, ?, ?, ?, L, ?, M],
      title: String,
      history: List[Given],
      when: Taking
  ) extends StepExpectation[EmptyTuple, L, M, Scenario.GivingUp](job.name, calls = None, job.metadata):
    override private[scenario] def outcome(expected: Outcome.Reacted): Scenario.GivingUp =
      Scenario.GivingUp(job.name, title, history, when, expected)
