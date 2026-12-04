package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Conflict
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Position
import io.taig.grimm.QueryItem
import io.taig.grimm.Reaction
import io.taig.grimm.Rejected
import io.taig.grimm.Tag
import io.taig.grimm.Unreactable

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
  * framework adapter turns the [[Result]] into assertions. What a command's decision throws is the one exception, in a
  * command scenario and in a reaction scenario's command alike: it is no outcome and no automation's defect, so it
  * escapes as it is, as the Store runner fails its effect with it.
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

  /** One step of `automation` for the scenario's trigger, appended after its history, as [[Reaction.step]] takes it: it
    * reads the history, the trigger included, its port answers from the scenario's port table, raising for a request
    * the table doesn't answer, and its command is decided with the scenario's supplied values over the history, guarded
    * like any other. What the automation throws is [[Result.Unreactable]]. What its command throws escapes as it is, as
    * in a command scenario.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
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
      def read(items: NonEmptyList[QueryItem]): Either[Throwable, List[Event[Any, Meta]]] =
        Right(events.filter(event => items.exists(_.matches(event.eventType, event.tags))))

      def answer(request: Any): Either[Throwable, Any] =
        table.toRight(IllegalStateException(s"${automation.name} calls no port")).flatMap(_.answer(request))

      def execute(
          command: Command[?, I, ?, ?, E, ?, Sup, Meta],
          input: I,
          metadata: Meta
      ): Either[Throwable, Either[Rejected[String] | Conflict, List[Outcome.Event]]] =
        supplied
          .toRight(IllegalStateException(s"${automation.name} issues no command"))
          .map(Interpreter.decide(model)(command)(input, _, metadata, events))
          .map:
            case Right(accept)   => Right(accept.events.map(Encode.event(_, Encode(schema.schema, metadata))))
            case Left(rejection) => Left(rejection)

      Reaction.step(automation, events.last)(read, answer, execute) match
        case Right(reaction) =>
          Encode.reaction(reaction, automation, Right(_)).fold(Result.Invalid(_), compare(scenario.expected, _))
        case Left(unreactable: Unreactable) => Result.unreactable(unreactable)
        // What `execute` raises passes through the step as it is, and so through the runner, as the command's throws do
        case Left(error) => throw error

    observed.fold(Result.Invalid(_), identity)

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
