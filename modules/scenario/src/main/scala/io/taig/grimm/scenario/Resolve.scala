package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.EventModel
import io.taig.grimm.EventType

/** Whether every name a scenario holds resolves in an event model: its element, the event types and versions of the
  * events it is given, the values it supplies, and the event types or the rejection it expects, which is the command's
  * own or that of a constraint guarding it. Payloads are left to the runners, which decode them through the
  * declarations the names resolve to.
  *
  * The decoder and every runner ask here, so a scenario that names something the model doesn't have is refused the same
  * way whether it was read from JSON or built in code.
  */
private object Resolve:
  def apply(model: EventModel[?, ?, ?, ?, ?], scenario: Scenario): Either[String, Unit] = scenario match
    case scenario: Scenario.Command => command(model, scenario).void
    case scenario: Scenario.Decode  => decode(model, scenario).void

  /** The event type of `model` that `scenario` is tied to, if it has the version the scenario's data is stored in. */
  def decode(model: EventModel[?, ?, ?, ?, ?], scenario: Scenario.Decode): Either[String, EventType[?, ?, ?]] =
    Decode.eventType(model.events, scenario.stored.eventType, scenario.stored.version)

  /** The command of `model` that `scenario` is tied to, once every name the scenario holds resolves. */
  def command[M](
      model: EventModel[?, ?, ?, ?, M],
      scenario: Scenario.Command
  ): Either[String, Command[?, ?, ?, ?, ?, ?, ?, M]] =
    for
      command <- model
        .command(scenario.command)
        .toRight(s"The event model ${model.name} has no command ${scenario.command}")
      _ <- scenario.history.traverse_(event => Decode.eventType(model.events, event.eventType, event.version))
      _ <- scenario.when.supplied.keys.toList.traverse_ : name =>
        Either.cond(command.supplies.exists(_._1 == name), (), s"${command.name} is supplied no $name")
      _ <- scenario.expected match
        case Outcome.Accepted(events, _) =>
          events.traverse_ : event =>
            Either.cond(
              command.emits.exists(_.name == event.eventType),
              (),
              s"${command.name} doesn't emit ${event.eventType}"
            )
        case Outcome.Rejected(rejection, _) =>
          Either.cond(
            model.rejections(command).exists(_.name == rejection),
            (),
            s"${command.name} has no rejection $rejection"
          )
    yield command
