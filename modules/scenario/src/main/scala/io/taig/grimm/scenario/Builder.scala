package io.taig.grimm.scenario

import io.taig.grimm.Command
import io.taig.grimm.Emitted
import io.taig.grimm.Rejected
import io.taig.grimm.Supply

import java.time.Instant
import java.util.UUID
import scala.NamedTuple.AnyNamedTuple
import scala.collection.immutable.SortedMap

/** Starts a scenario of `command`, titled uniquely among the scenarios of that command. */
def scenario[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
    command: Command[N, I, Rep, S, E, Rej, Sup, M],
    title: String
): CommandScenario.Setup[N, I, Rep, S, E, Rej, Sup, M] = CommandScenario.Setup(command, title, history = Nil)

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
      command: Command[N, I, Rep, S, E, Rej, Sup, M],
      title: String,
      history: List[Emitted[String]]
  ):
    /** The events in the store before the command is executed, in order. They are stamped with the metadata of `when`.
      */
    def givenEvents(events: Emitted[String]*): Setup[N, I, Rep, S, E, Rej, Sup, M] =
      Setup(command, title, history ++ events)

    /** Executes the command with `input`, the caller's `metadata` and the pinned `supplied` values. */
    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    def when(input: I, metadata: M, supplied: Sup): Expectation[N, I, Rep, S, E, Rej, Sup, M] =
      val meta = Encode(command.metadata.schema, metadata)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      val values = supplied.asInstanceOf[Product].productIterator.toList
      Expectation(
        command,
        title,
        history.zipWithIndex.map((event, index) => past(event, meta, index)),
        When(
          input = Encode(command.input, input),
          metadata = meta,
          supplied = SortedMap.from(command.supplies.zip(values).map { case ((name, supply), value) =>
            name -> encode(supply, value)
          })
        ),
        meta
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
      command: Command[N, I, Rep, S, E, Rej, Sup, M],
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

    private def outcome(expected: Outcome): Scenario.Command =
      Scenario.Command(command.name, title, history, when, expected)

  /** The `index`th event of the history, with an id and a time recorded that only depend on its place. */
  private def past(event: Emitted[String], metadata: io.circe.Json, index: Int): Given =
    Given(
      eventType = event.eventType.name,
      version = event.eventType.version,
      data = Encode(event.eventType.schema, event.data),
      metadata = metadata,
      id = new UUID(0, index.toLong + 1),
      recorded = Instant.EPOCH.plusSeconds(index.toLong)
    )
