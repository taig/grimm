package io.taig.grimm.scenario

import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Constraint
import io.taig.grimm.Delivery
import io.taig.grimm.Emitted
import io.taig.grimm.EventType
import io.taig.grimm.Held
import io.taig.grimm.Lookup
import io.taig.grimm.Metadata
import io.taig.grimm.Port
import io.taig.grimm.ReadModel
import io.taig.grimm.Rejected
import io.taig.grimm.Supply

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
    readModel: ReadModel[N, S, K, D, M, ?],
    title: String
): ReadScenario.Setup[N, S, K, D, M] = ReadScenario.Setup(readModel, title, history = Nil)

/** Starts a scenario of `automation`, titled uniquely among the scenarios of that automation. */
def scenario[N <: String, T <: String, A, S, P <: Tuple, I, E <: String, Sup <: AnyNamedTuple, M](
    automation: Automation[N, T, A, S, P, I, E, Sup, M],
    title: String
): ReactionScenario.Setup[N, T, A, S, P, I, E, Sup, M] = ReactionScenario.Setup(automation, title, history = Nil)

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
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def when(input: I, metadata: M, supplied: Sup): Expectation[N, I, Rep, S, E, Rej, Sup, M] =
      val encodedMetadata = Encode(command.metadata.schema, metadata)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      val values = supplied.asInstanceOf[Product].productIterator.toList
      Expectation(
        command,
        title,
        history.zipWithIndex.map((event, index) => past(event, encodedMetadata, index)),
        When(
          input = Encode(command.input, input),
          metadata = encodedMetadata,
          supplied = SortedMap.from(command.supplies.zip(values).map { case ((name, supply), value) =>
            name -> encode(supply, value)
          })
        ),
        encodedMetadata
      )

    /** Executes a command that is supplied nothing. */
    def when(input: I, metadata: M)(using empty: NamedTuple.Empty =:= Sup): Expectation[N, I, Rep, S, E, Rej, Sup, M] =
      when(input, metadata, empty(NamedTuple.Empty))

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private def encode[A](supply: Supply[A], value: Any): io.circe.Json = Encode(supply.schema, value.asInstanceOf[A])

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
      readModel: ReadModel[N, S, K, D, M, ?],
      title: String,
      history: List[Given]
  ):
    /** The events in the store, after the ones given so far, written in the current version of their event types and
      * stamped with `metadata`.
      */
    def givenEvents(metadata: M)(events: Emitted[String]*)(using schema: Metadata[M]): Setup[N, S, K, D, M] =
      val encodedMetadata = Encode(schema.schema, metadata)
      val stamped = events.toList.zipWithIndex.map: (event, index) =>
        past(
          Past(event.eventType.name, event.eventType.version, Encode.data(event)),
          encodedMetadata,
          history.size + index
        )
      Setup(readModel, title, history ++ stamped)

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

/** The typed builder of a reaction scenario. The events, the trigger, the port table, the request made and what the
  * command emits are checked against the declarations at compile time.
  */
object ReactionScenario:
  /** The requests of the one port of the ports `P` an automation calls, and nothing for one that calls none, so that no
    * request can be stated for it.
    */
  type Request[P <: Tuple] = P match
    case Port[?, q, ?] *: EmptyTuple => q
    case EmptyTuple                  => Nothing

  /** The responses of the one port of the ports `P` an automation calls, and nothing for one that calls none. */
  type Response[P <: Tuple] = P match
    case Port[?, ?, r] *: EmptyTuple => r
    case EmptyTuple                  => Nothing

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
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def when(trigger: Emitted[T], metadata: M, supplied: Sup): Expectation[N, T, A, S, P, I, E, Sup, M] =
      val encodedMetadata = Encode(automation.metadata.schema, metadata)
      val supplies = automation.command.fold(Nil)(_.supplies)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      val values = supplied.asInstanceOf[Product].productIterator.toList
      val events = history :+ Past(trigger.eventType.name, trigger.eventType.version, Encode.data(trigger))
      val stamped = events.zipWithIndex.map((event, index) => past(event, encodedMetadata, index))
      Expectation(
        automation,
        title,
        stamped.init,
        Trigger(
          event = stamped.last,
          supplied = SortedMap.from(supplies.zip(values).map { case ((name, supply), value) =>
            name -> encode(supply, value)
          }),
          portTable = Nil
        )
      )

    /** `trigger` triggers an automation whose command is supplied nothing, or that issues none. */
    def when(trigger: Emitted[T], metadata: M)(using
        empty: NamedTuple.Empty =:= Sup
    ): Expectation[N, T, A, S, P, I, E, Sup, M] = when(trigger, metadata, empty(NamedTuple.Empty))

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private def encode[X](supply: Supply[X], value: Any): io.circe.Json = Encode(supply.schema, value.asInstanceOf[X])

  /** What a reaction scenario expects. An automation that calls a port makes its request before it issues its command,
    * so every outcome after the call states the request, and an automation that calls none states none.
    */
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
  ):
    /** The port the automation calls answers `request` with `response`: a row of the port table, which answers every
      * request the automation makes that is the same JSON. Compiles only for an automation that calls a port.
      */
    def answering(request: Request[P], response: Response[P]): Expectation[N, T, A, S, P, I, E, Sup, M] =
      val answer = Answer(asked(request), Encode(port[Request[P], Response[P]].response, response))
      Expectation(automation, title, history, when.copy(portTable = when.portTable :+ answer))

    /** The automation issues its command, which is accepted with exactly `events`, in order, stamped with `metadata`:
      * the metadata the automation issues it with. Compiles only for an automation that calls no port.
      */
    def thenIssued(events: List[Emitted[E]], metadata: M)(using EmptyTuple =:= P): Scenario.Reaction =
      outcome(Outcome.Issued(request = None, issued(events, metadata)))

    /** The automation calls its port with `request`, then issues its command, which is accepted with exactly `events`,
      * in order, stamped with `metadata`: the metadata the automation issues it with.
      */
    def thenIssued(request: Request[P], events: List[Emitted[E]], metadata: M): Scenario.Reaction =
      outcome(Outcome.Issued(Some(asked(request)), issued(events, metadata)))

    /** The automation issues its command, which is rejected with `rejection`, which the automation drops. Compiles only
      * for an automation that calls no port.
      */
    def thenDropped(rejection: Rejected[String])(using EmptyTuple =:= P): Scenario.Reaction =
      outcome(Encode.dropped(request = None, rejection))

    /** The automation calls its port with `request`, then issues its command, which is rejected with `rejection`, which
      * the automation drops.
      */
    def thenDropped(request: Request[P], rejection: Rejected[String]): Scenario.Reaction =
      outcome(Encode.dropped(Some(asked(request)), rejection))

    /** The automation issues its command, which is rejected with `rejection`, which the automation doesn't drop, so it
      * stops at the event. Compiles only for an automation that calls no port.
      */
    def thenUndropped(rejection: Rejected[String])(using EmptyTuple =:= P): Scenario.Reaction =
      outcome(Encode.undropped(request = None, rejection))

    /** The automation calls its port with `request`, then issues its command, which is rejected with `rejection`, which
      * the automation doesn't drop, so it stops at the event.
      */
    def thenUndropped(request: Request[P], rejection: Rejected[String]): Scenario.Reaction =
      outcome(Encode.undropped(Some(asked(request)), rejection))

    /** The automation calls its port with `request`, and issues no command. */
    def thenCalled(request: Request[P])(using Nothing =:= I): Scenario.Reaction =
      outcome(Outcome.Called(asked(request)))

    /** The automation calls its port with `request`, which the port table doesn't answer, so it stops at the event. */
    def thenUnanswered(request: Request[P]): Scenario.Reaction = outcome(Outcome.Unanswered(asked(request)))

    /** The automation builds no request for its port, or no input for the command it issues if it calls none, from the
      * event and its state, so it calls and issues nothing.
      */
    def thenSkipped: Scenario.Reaction = outcome(Outcome.Skipped(request = None))

    /** The automation calls its port with `request`, then builds no input for its command from the event, its state and
      * the response, so it issues nothing.
      */
    def thenSkipped(request: Request[P]): Scenario.Reaction = outcome(Outcome.Skipped(Some(asked(request))))

    /** The event doesn't trigger the automation: it lacks a bare tag the automation is narrowed by. */
    def thenIdle: Scenario.Reaction = outcome(Outcome.Idle)

    private def issued(events: List[Emitted[E]], metadata: M): List[Outcome.Event] =
      val encodedMetadata = Encode(automation.metadata.schema, metadata)
      events.map(Encode.event(_, encodedMetadata))

    // A request or a response is only ever given for the port that the type `P` names, the one the automation calls
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf", "scalafix:DisableSyntax.throw"))
    private def port[Q, R]: Port[?, Q, R] =
      automation.port
        .getOrElse(throw IllegalStateException(s"${automation.name} calls no port"))
        .asInstanceOf[Port[?, Q, R]]

    private def asked(request: Request[P]): io.circe.Json = Encode(port[Request[P], Response[P]].request, request)

    private def outcome(expected: Outcome.Reacted): Scenario.Reaction =
      Scenario.Reaction(automation.name, title, history, when, expected)
