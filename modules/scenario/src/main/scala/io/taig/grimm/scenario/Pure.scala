package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Position
import io.taig.grimm.Rejected

import scala.NamedTuple.AnyNamedTuple

/** The Pure runner: decides a scenario with the pure interpreter over its history as a plain list of events, with no
  * store, no effect type and no cryptography, so it runs on the JVM and on JS.
  *
  * It interprets the event model: a scenario runs the model's own declaration of its element, and an event model that
  * [[EventModel#validate]] finds violations in fails every run before any scenario is decided.
  *
  * It observes the actual outcome as the same data the expected one is written in and never throws or asserts: a
  * framework adapter turns the [[Result]] into assertions.
  */
final class Pure[M](model: EventModel[?, ?, ?, M]):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  def run(scenario: Scenario): Result = violations match
    case Some(violations) => Result.InvalidModel(violations)
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          model
            .command(scenario.command.name)
            .fold(Result.Invalid(s"The event model ${model.name} has no command ${scenario.command.name}"))(
              command(_, scenario)
            )

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, Meta](
      command: Command[N, I, Rep, S, E, Rej, Sup, Meta],
      scenario: Scenario.Command
  ): Result =
    val observed = for
      history <- scenario.history.zipWithIndex.traverse((event, index) => past(command, event, index))
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when)
    yield Interpreter.decide(command)(input, supplied, metadata, history) match
      case Left(rejection) => Encode.rejection(rejection)
      case Right(accept)   =>
        // The runtime stamps every emitted event with the caller's metadata
        val stamped = Encode(command.metadata.schema, metadata)
        Outcome.Accepted(accept.events.map(Encode.event(_, stamped)), Encode(command.reply, accept.reply))

    observed.fold(
      Result.Invalid(_),
      actual => if actual == scenario.expected then Result.Passed else Result.Failed(scenario.expected, actual)
    )

  /** An event of the history as the interpreter receives it: decoded through its event type, with tags derived from its
    * data. Positions follow the history's order.
    */
  private def past[Meta](
      command: Command[?, ?, ?, ?, ?, ?, ?, Meta],
      event: Given,
      index: Int
  ): Either[String, Event[Any, Meta]] =
    for
      emitted <- Decode.event(model.events, event)
      metadata <- Decode(command.metadata.schema, event.metadata, s"metadata of ${event.eventType}")
    yield Event(
      event.id,
      event.eventType,
      emitted.data,
      emitted.tags,
      Position(index.toLong + 1),
      event.recorded,
      metadata
    )
