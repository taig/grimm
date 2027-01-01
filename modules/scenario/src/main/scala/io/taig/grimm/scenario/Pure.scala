package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Job
import io.taig.grimm.Metadata
import io.taig.grimm.NormalForm
import io.taig.grimm.Personal
import io.taig.grimm.Port
import io.taig.grimm.Position
import io.taig.grimm.Projection
import io.taig.grimm.QueryItem
import io.taig.grimm.Reaction
import io.taig.grimm.Rejected
import io.taig.grimm.Tag
import io.taig.grimm.Unreactable

import scala.NamedTuple.AnyNamedTuple

/** The Pure runner: decides a command scenario with the pure interpreter over its history as a plain list of events,
  * takes one step of a reaction scenario's automation over its history and the event that triggers it, or of a job over
  * its history and the row it takes, which it folds as a store does, and decodes a decode scenario's stored data
  * through its event type, with no store, no effect type and no cryptography, so it runs on the JVM and on JS. The
  * personal values of a subject that an erasure event of the history erases read shredded throughout the history, as
  * they do once a store's erasure runner passed the event. A read scenario needs a store's read model rows, so its type
  * leaves them to the Store runner.
  *
  * It interprets the event model: a scenario runs the model's own declaration of its element, and an event model that
  * [[EventModel#validate]] finds violations in fails every run before any scenario is decided.
  *
  * It observes the actual outcome as the same data the expected one is written in and never throws or asserts: a
  * framework adapter turns the [[Result]] into assertions. What a command's decision throws is the one exception, in a
  * command scenario and in an automation's or a job's command alike: it is no outcome and no defect of theirs, so it
  * escapes as it is, as the Store runner fails its effect with it.
  */
final class Pure[M](model: EventModel[?, ?, ?, ?, ?, ?, ?, M]):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  def run(
      scenario: Scenario.Command | Scenario.Decode | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp
  ): Result = violations match
    case Some(violations) => Result.InvalidModel(violations)
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          Resolve.command(model, scenario).fold(Result.Invalid(_), command(_, scenario))
        case scenario: Scenario.Decode   => decode(scenario)
        case scenario: Scenario.Reaction =>
          Resolve.reaction(model, scenario).fold(Result.Invalid(_), reaction(_, scenario))
        case scenario: Scenario.Attempt =>
          Resolve.attempt(model, scenario).fold(Result.Invalid(_), attempt(_, scenario))
        case scenario: Scenario.GivingUp =>
          Resolve.givingUp(model, scenario).fold(Result.Invalid(_), givingUp(_, scenario))

  /** One step of `automation` for the scenario's trigger, appended after its history, as [[Reaction.step]] takes it: it
    * reads the history, the trigger included, its port answers from the scenario's port table, raising for a request
    * the table doesn't answer, and its command is decided with the scenario's supplied values over the history, guarded
    * like any other. What the automation throws is [[Result.Unreactable]]. What its command throws escapes as it is, as
    * in a command scenario.
    */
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
      val reaction = Reaction.step(automation, events.last)(
        read(events),
        answer(automation.name, table),
        (command, input, metadata) =>
          supplied
            .toRight(IllegalStateException(s"${automation.name} issues no command"))
            .map(decide(command, _, events)(input, metadata))
      )
      judge(reaction, automation.port, scenario.expected)
    observed.fold(Result.Invalid(_), identity)

  /** One attempt of `job` at the scenario's row, as [[Reaction.step]] takes it, with the same dependencies as an
    * automation's step has in [[reaction]].
    */
  private def attempt[K, S, E <: String, Sup <: AnyNamedTuple, Meta](
      job: Job[?, K, S, ?, E, Sup, ?, ?, Meta],
      scenario: Scenario.Attempt
  ): Result =
    val observed = for
      events <- shredded(job.metadata, scenario.history, after = Nil)
      supplied <- Decode.supplied(job.command, scenario.when.supplied)
      table <- job.port.traverse(PortTable(_, scenario.portTable))
      taken <- taken(job, scenario.when, events)
    yield
      val reaction = stepping(taken):
        Reaction.step(job, _)(
          read(events),
          answer(job.name, table),
          [I] => (command, input: I, metadata) => Right(decide(command, supplied, events)(input, metadata))
        )
      judge(reaction, job.port, scenario.expected)
    observed.fold(Result.Invalid(_), identity)

  /** What `job` does with the scenario's row once its last attempt failed, as [[Reaction.givingUp]] takes it. */
  private def givingUp[K, S, E <: String, Sup <: AnyNamedTuple, Meta](
      job: Job[?, K, S, ?, ?, ?, E, Sup, Meta],
      scenario: Scenario.GivingUp
  ): Result =
    val observed = for
      events <- shredded(job.metadata, scenario.history, after = Nil)
      supplied <- Decode.supplied(job.lastCommand, scenario.when.supplied)
      taken <- taken(job, scenario.when, events)
    yield
      val reaction = stepping(taken):
        Reaction.givingUp(job, _)(
          read(events),
          [I] => (command, input: I, metadata) => Right(decide(command, supplied, events)(input, metadata))
        )
      judge(reaction, port = None, scenario.expected)
    observed.fold(Result.Invalid(_), identity)

  /** The row that `job` takes for the key and at the time of `when`, unless there is none or its lookup doesn't find it
    * then: folded from the `events` of its key, as a store folds it, and compared as a store compares it.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def taken[K, S, Meta](
      job: Job[?, K, S, ?, ?, ?, ?, ?, Meta],
      when: Taking,
      events: List[Event[Any, Meta]]
  ): Either[String, Option[Job.Taken[K, S]]] =
    val readModel = job.lookup.readModel
    // The event model declares the read model, as `validate` checked, so its events carry the metadata of the model's
    val projection = readModel.projection.asInstanceOf[Projection[?, S, K, ?, Meta]]
    val folded = events.filter: event =>
      projection.handles(event.eventType) && projection.keys(event.tags).contains(when.key)
    for
      key <- projection.key(when.key)
      // A store reads the state it kept of a row again before it folds the next event into it
      state <- folded.foldLeftM(projection.initial): (state, event) =>
        val next = Encode(readModel.schema, projection.fold(state, event, key))
        Decode(readModel.schema, NormalForm(next), s"row of ${readModel.name}")
      found <- job.taking.finds(state, when.at)
    yield folded.lastOption.filter(_ => found).map(last => Job.Taken((key = key, state = state), last.position))

  /** Takes `step` for the row that a job took, `taken`, which is idle without one. */
  private def stepping[K, S, R](taken: Option[Job.Taken[K, S]])(
      step: Job.Taken[K, S] => Either[Throwable, Reaction[Any, R]]
  ): Either[Throwable, Reaction[Any, R]] = taken.fold(Right(Reaction.Idle))(step)

  /** What selects `events`, as a step reads them. */
  private def read[Meta](
      events: List[Event[Any, Meta]]
  )(items: NonEmptyList[QueryItem]): Either[Throwable, List[Event[Any, Meta]]] =
    Right(events.filter(event => items.exists(_.matches(event.eventType, event.tags))))

  /** The response of `table` to `request`, which the automation or job `name` made of its port. */
  private def answer(name: String, table: Option[PortTable])(request: Any): Either[Throwable, Any] =
    table.toRight(IllegalStateException(s"$name calls no port")).flatMap(_.answer(request))

  /** What `command`, which an automation or a job issues, is decided as over `events`. */
  private def decide[I, E <: String, Sup <: AnyNamedTuple, Meta](
      command: Command[?, I, ?, ?, E, ?, Sup, Meta],
      supplied: Sup,
      events: List[Event[Any, Meta]]
  )(input: I, metadata: Meta): Either[Rejected[String], List[Outcome.Event]] =
    Interpreter.decide(model)(command)(input, supplied, metadata, events) match
      case Right(accept)   => Right(accept.events.map(Encode.event(_, Encode(command.metadata.schema, metadata))))
      case Left(rejection) => Left(rejection)

  /** What a scenario that expects `expected` ends in, if its step led to `reaction`, calling `port`, if any. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  private def judge(
      reaction: Either[Throwable, Reaction[Any, List[Outcome.Event]]],
      port: Option[Port[?, ?, ?]],
      expected: Outcome.Reacted
  ): Result = reaction match
    case Right(reaction) =>
      Encode.reaction(reaction, port, Right(_)).fold(Result.Invalid(_), Result.compare(expected, _))
    case Left(unreactable: Unreactable) => Result.unreactable(unreactable)
    // What the command throws passes through the step as it is, and so through the runner
    case Left(error) => throw error

  /** Reads the stored data through its event type, by its version's reader and every upcaster after it. */
  private def decode(scenario: Scenario.Decode): Result =
    val observed = for
      _ <- Resolve.decode(model, scenario)
      (emitted, _) <- Decode.event(model.events, model.events.metadata, scenario.stored)
    yield Outcome.Decoded(Encode.data(emitted))
    observed.fold(Result.Invalid(_), Result.compare(scenario.expected, _))

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, Meta](
      command: Command.WithSchemas[N, I, Rep, S, E, Rej, Sup, Meta],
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

    observed.fold(Result.Invalid(_), Result.compare(scenario.expected, _))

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
