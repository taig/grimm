package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Position
import io.taig.grimm.Rejected
import io.taig.grimm.Tag

import scala.NamedTuple.AnyNamedTuple

/** The Pure runner: decides a command scenario with the pure interpreter over its history as a plain list of events,
  * takes one step of a reaction scenario's automation over its history and the event that triggers it, and decodes a
  * decode scenario's stored data through its event type, with no store, no effect type and no cryptography, so it runs
  * on the JVM and on JS. The personal values of a subject that an erasure event of the history erases read shredded
  * throughout the history, as they do once a store's erasure runner passed the event. A read scenario needs a store's
  * read model rows, so its type leaves them to the Store runner.
  *
  * It interprets the event model: a scenario runs the model's own declaration of its element, and an event model that
  * [[EventModel#validate]] finds violations in fails every run before any scenario is decided.
  *
  * It observes the actual outcome as the same data the expected one is written in and never throws or asserts: a
  * framework adapter turns the [[Result]] into assertions.
  */
final class Pure[M](model: EventModel[?, ?, ?, ?, ?, ?, M]):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  def run(scenario: Scenario.Command | Scenario.Decode | Scenario.Reaction): Result = violations match
    case Some(violations) => Result.InvalidModel(violations)
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          Resolve.command(model, scenario).fold(Result.Invalid(_), command(_, scenario))
        case scenario: Scenario.Decode   => decode(scenario)
        case scenario: Scenario.Reaction =>
          Resolve.reaction(model, scenario).fold(Result.Invalid(_), reaction(_, scenario))

  /** One step of `automation` for the scenario's trigger, appended after its history: nothing if the trigger lacks a
    * bare tag the automation is narrowed by. Else it builds the port's request from its model's state at the head, the
    * trigger included, which the scenario's port table answers, then the command's input from the response, and decides
    * the command it issues with it, guarded like any other.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def reaction[A, S, I, E <: String, Sup <: AnyNamedTuple, Meta](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, Meta],
      scenario: Scenario.Reaction
  ): Result =
    val schema = automation.metadata
    val observed = for
      events <- shredded(schema, scenario.history, scenario.when.event :: Nil)
      supplied <- automation.command.traverse(Decode.supplied(_, scenario.when.supplied))
      table <- automation.call.traverse(call => PortTable(call.port, scenario.when.portTable))
    yield
      // Resolving the scenario held the trigger to an event type the automation is triggered by, whose data is `A`
      val trigger = events.last.asInstanceOf[Event[A, Meta]]
      if !automation.trigger.matches(trigger.eventType, trigger.tags) then Outcome.Idle
      else
        val state = Interpreter.state(automation)(trigger, events)
        // The request the automation made, and the response that answered it, `()` if it calls no port
        val answered: Either[Outcome.Reacted, (Option[io.circe.Json], Any)] =
          (automation.call, table) match
            case (Some(call), Some(table)) =>
              call.request(trigger, state) match
                case None          => Left(Outcome.Skipped(request = None))
                case Some(request) =>
                  val (asked, response) = table(request)
                  response.map(Some(asked) -> _).toRight(Outcome.Unanswered(asked))
            case _ => Right(None -> ())
        answered.fold(
          identity,
          (request, response) =>
            (automation.issue, supplied) match
              case (Some(issue), Some(supplied)) =>
                issue.input(trigger, state, response) match
                  case None        => Outcome.Skipped(request)
                  case Some(input) =>
                    val metadata = issue.metadata(trigger)
                    Interpreter.decide(model)(issue.command)(input, supplied, metadata, events) match
                      case Right(accept) =>
                        Outcome.Issued(request, accept.events.map(Encode.event(_, Encode(schema.schema, metadata))))
                      case Left(rejection) =>
                        if automation.dropping(rejection) then Encode.dropped(request, rejection)
                        else Encode.undropped(request, rejection)
              // An automation issues a command, calls a port, or both, so this one called its port
              case _ => request.fold(Outcome.Skipped(request = None))(Outcome.Called(_))
        )

    observed.fold(Result.Invalid(_), compare(scenario.expected, _))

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
      history <- shredded(command.metadata, scenario.history, after = Nil)
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when.supplied)
    yield Interpreter.decide(model)(command)(input, supplied, metadata, history) match
      case Left(rejection) => Encode.rejection(rejection)
      case Right(accept)   =>
        // The runtime stamps every emitted event with the caller's metadata
        val stamped = Encode(command.metadata.schema, metadata)
        Outcome.Accepted(accept.events.map(Encode.event(_, stamped)), Encode(command.reply, accept.reply))

    observed.fold(Result.Invalid(_), compare(scenario.expected, _))

  /** `history` and then the events `after` it, as the interpreter receives them, with the personal values of every
    * subject that an erasure event of `history` erases shredded throughout.
    */
  private def shredded[Meta](
      schema: Metadata[Meta],
      history: List[Given],
      after: List[Given]
  ): Either[String, List[Event[Any, Meta]]] =
    def read(events: List[Given]) =
      events.zipWithIndex.traverse((event, index) => past(schema, event, index))
    read(history).flatMap: unerased =>
      val subjects = erased(unerased)
      if subjects.isEmpty then read(history ++ after)
      else read((history ++ after).map(event => event.copy(data = Personal.shred(event.data, subjects.contains))))

  /** The subjects that the erasure events of `history` erase, whose personal values read shredded throughout it, as
    * they do in a store once the erasure runner passed those events, which the Store runner lets it do before it
    * decides.
    */
  private def erased(history: List[Event[Any, ?]]): Set[Tag] =
    val erasing = model.erasing
    history.flatMap(event => event.tags.filter(tag => erasing.get(event.eventType).exists(_(tag.tagType)))).toSet

  private def compare(expected: Outcome, actual: Outcome): Result =
    if actual == expected then Result.Passed else Result.Failed(expected, actual)

  /** An event of the history as the interpreter receives it: read through its event type at the version it is stored
    * in, upcast to the current one, with tags derived from the current data. Positions follow the history's order.
    */
  private def past[Meta](schema: Metadata[Meta], event: Given, index: Int): Either[String, Event[Any, Meta]] =
    Decode
      .event(model.events, schema, event)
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
