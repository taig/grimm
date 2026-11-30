package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Personal
import io.taig.grimm.Position
import io.taig.grimm.Rejected
import io.taig.grimm.Tag

import scala.NamedTuple.AnyNamedTuple

/** The Pure runner: decides a command scenario with the pure interpreter over its history as a plain list of events,
  * and decodes a decode scenario's stored data through its event type, with no store, no effect type and no
  * cryptography, so it runs on the JVM and on JS. The personal values of a subject that an erasure event of the history
  * erases read shredded throughout the history, as they do once a store's erasure runner passed the event. A read
  * scenario needs a store's read model rows, so its type leaves them to the Store runner.
  *
  * It interprets the event model: a scenario runs the model's own declaration of its element, and an event model that
  * [[EventModel#validate]] finds violations in fails every run before any scenario is decided.
  *
  * It observes the actual outcome as the same data the expected one is written in and never throws or asserts: a
  * framework adapter turns the [[Result]] into assertions.
  */
final class Pure[M](model: EventModel[?, ?, ?, ?, ?, M]):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  def run(scenario: Scenario.Command | Scenario.Decode): Result = violations match
    case Some(violations) => Result.InvalidModel(violations)
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          Resolve.command(model, scenario).fold(Result.Invalid(_), command(_, scenario))
        case scenario: Scenario.Decode => decode(scenario)

  /** Reads the stored data through its event type, by its version's reader and every upcaster after it. */
  private def decode(scenario: Scenario.Decode): Result =
    val observed = for
      _ <- Resolve.decode(model, scenario)
      (emitted, _) <- Decode.event(model.events, model.events.metadata, scenario.stored)
    yield Outcome.Decoded(Encode.data(emitted))
    observed.fold(Result.Invalid(_), compare(scenario.expected, _))

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, Meta](
      command: Command[N, I, Rep, S, E, Rej, Sup, Meta],
      scenario: Scenario.Command
  ): Result =
    val observed = for
      unerased <- scenario.history.zipWithIndex.traverse((event, index) => past(command, event, index))
      subjects = erased(unerased)
      history <-
        if subjects.isEmpty then Right(unerased)
        else
          scenario.history.zipWithIndex.traverse: (event, index) =>
            past(command, event.copy(data = Personal.shred(event.data, subjects.contains)), index)
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when)
    yield Interpreter.decide(model)(command)(input, supplied, metadata, history) match
      case Left(rejection) => Encode.rejection(rejection)
      case Right(accept)   =>
        // The runtime stamps every emitted event with the caller's metadata
        val stamped = Encode(command.metadata.schema, metadata)
        Outcome.Accepted(accept.events.map(Encode.event(_, stamped)), Encode(command.reply, accept.reply))

    observed.fold(Result.Invalid(_), compare(scenario.expected, _))

  /** The subjects that the erasure events of `history` erase, whose personal values read shredded throughout it, as
    * they do in a store once the erasure runner passed those events, which the Store runner lets it do before it
    * decides.
    */
  private def erased(history: List[Event[Any, ?]]): Set[Tag] =
    val erasing = model.events.types.map(eventType => (eventType.name: String) -> eventType.erasing.toSet).toMap
    history.flatMap(event => event.tags.filter(tag => erasing.get(event.eventType).exists(_(tag.tagType)))).toSet

  private def compare(expected: Outcome, actual: Outcome): Result =
    if actual == expected then Result.Passed else Result.Failed(expected, actual)

  /** An event of the history as the interpreter receives it: read through its event type at the version it is stored
    * in, upcast to the current one, with tags derived from the current data. Positions follow the history's order.
    */
  private def past[Meta](
      command: Command[?, ?, ?, ?, ?, ?, ?, Meta],
      event: Given,
      index: Int
  ): Either[String, Event[Any, Meta]] =
    Decode
      .event(model.events, command.metadata, event)
      .map: (emitted, metadata) =>
        Event(
          event.id,
          event.eventType,
          emitted.data,
          emitted.tags,
          Position(index.toLong + 1),
          event.recorded,
          metadata
        )
