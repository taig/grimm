package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Interpreter
import io.taig.grimm.Position
import io.taig.grimm.Rejected
import io.taig.otter.JsonCirce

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
      input <- decode(command.input, scenario.when.input, "input")
      metadata <- decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- supplied(command, scenario.when)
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
      eventType <- model.events.find(event.eventType).toRight(s"Unknown event type ${event.eventType}")
      _ <- Either.cond(
        event.version == eventType.version,
        (),
        s"${event.eventType} has no version ${event.version}, only ${eventType.version}"
      )
      (data, tags) <- derive(eventType, event)
      metadata <- decode(command.metadata.schema, event.metadata, s"metadata of ${event.eventType}")
    yield Event(event.id, event.eventType, data, tags, Position(index.toLong + 1), event.recorded, metadata)

  private def derive[A](eventType: EventType[?, A, ?], event: Given): Either[String, (A, List[io.taig.grimm.Tag])] =
    decode(eventType.schema, event.data, event.eventType).map(data => (data, eventType.tagsOf(data)))

  /** The supplied values as the named tuple `decide` receives, in the order the command declares them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def supplied[Sup <: AnyNamedTuple](
      command: Command[?, ?, ?, ?, ?, ?, Sup, ?],
      when: When
  ): Either[String, Sup] =
    command.supplies
      .traverse: (name, supply) =>
        when.supplied.get(name).toRight(s"No value supplied for $name").flatMap(decode(supply.schema, _, name))
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])

  private def decode[A](schema: io.taig.otter.Json[A], json: io.circe.Json, what: String): Either[String, A] =
    JsonCirce.decoder(schema).decodeJson(json).leftMap(failure => s"Can't decode the $what: ${failure.getMessage}")
