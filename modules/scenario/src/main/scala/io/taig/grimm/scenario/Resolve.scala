package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.DateTime
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Job
import io.taig.grimm.Lookup
import io.taig.grimm.Reaction
import io.taig.grimm.ReadModel

/** Whether every name a scenario holds resolves in an event model: its element, the event types and versions of the
  * events it is given, the values it supplies, the event types or the rejection it expects, which is the command's own
  * or that of a constraint guarding it, the values of a read model's key, one of each kept-by tag type, and a read
  * model's lookup with an argument that each of its filters reads. Payloads are left to the runners, which decode them
  * through the declarations the names resolve to.
  *
  * The decoder and every runner ask here, so a scenario that names something the model doesn't have is refused the same
  * way whether it was read from JSON or built in code.
  */
private object Resolve:
  def apply(model: EventModel[?, ?, ?, ?, ?, ?, ?, ?], scenario: Scenario): Either[String, Unit] = scenario match
    case scenario: Scenario.Command  => command(model, scenario).void
    case scenario: Scenario.Decode   => decode(model, scenario).void
    case scenario: Scenario.Read     => read(model, scenario).void
    case scenario: Scenario.Reaction => reaction(model, scenario).void
    case scenario: Scenario.Attempt  => attempt(model, scenario).void
    case scenario: Scenario.GivingUp => givingUp(model, scenario).void

  /** The automation of `model` that `scenario` is tied to, once every name the scenario holds resolves: the event that
    * triggers it is of a type it is triggered by, the values it supplies are its command's, it has a port table only if
    * it calls a port, and the outcome it is expected to lead to is one it reaches, by [[Reaction.reaches]].
    */
  def reaction[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.Reaction
  ): Either[String, Automation[?, ?, ?, ?, ?, ?, ?, ?, M]] =
    for
      automation <- model
        .automation(scenario.automation)
        .toRight(s"The event model ${model.name} has no automation ${scenario.automation}")
      trigger = scenario.when.event
      _ <- (scenario.history :+ trigger).traverse_(event =>
        Decode.eventType(model.events, event.eventType, event.version)
      )
      _ <- Either.cond(
        automation.triggers.exists(_.name == trigger.eventType),
        (),
        s"${automation.name} isn't triggered by ${trigger.eventType}"
      )
      _ <- scenario.when.supplied.keys.toList.traverse_ : name =>
        Either.cond(
          automation.command.exists(_.supplies.exists(_._1 == name)),
          (),
          automation.command.fold(s"${automation.name} issues no command, so it is supplied no $name")(command =>
            s"${command.name} is supplied no $name"
          )
        )
      _ <- Either.cond(
        scenario.when.portTable.isEmpty || automation.port.isDefined,
        (),
        s"${automation.name} calls no port, so nothing answers it"
      )
      _ <- Reaction.reaches(model, automation)(ending(scenario.expected))
    yield automation

  /** The job of `model` that `scenario` is tied to, once every name the scenario holds resolves, as [[picking]] says:
    * it has a port table only if the job calls a port, and the outcome it is expected to lead to is one that an attempt
    * reaches, by [[Reaction.reaches]].
    */
  def attempt[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.Attempt
  ): Either[String, Job[?, ?, ?, ?, ?, ?, ?, ?, M]] =
    for
      job <- picking(model, scenario.job, scenario.history, scenario.when)(_.command)
      _ <- Either.cond(
        scenario.portTable.isEmpty || job.port.isDefined,
        (),
        s"${job.name} calls no port, so nothing answers it"
      )
      _ <- Reaction.reaches(model, job)(ending(scenario.expected))
    yield job

  /** The job of `model` that `scenario` is tied to, once every name the scenario holds resolves, as [[picking]] says:
    * the outcome it is expected to lead to is one that giving up reaches, by [[Reaction.reachesGivingUp]].
    */
  def givingUp[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.GivingUp
  ): Either[String, Job[?, ?, ?, ?, ?, ?, ?, ?, M]] =
    for
      job <- picking(model, scenario.job, scenario.history, scenario.when)(_.lastCommand)
      _ <- Reaction.reachesGivingUp(model, job)(ending(scenario.expected))
    yield job

  /** The job of `model` named `name`, if the event types of `history` resolve, `when` names a key of the projection of
    * its read model and a time that every store holds, and the values it supplies are those of the `issued` one of its
    * two commands.
    */
  private def picking[M](model: EventModel[?, ?, ?, ?, ?, ?, ?, M], name: String, history: List[Given], when: Pick)(
      issued: Job[?, ?, ?, ?, ?, ?, ?, ?, M] => Command[?, ?, ?, ?, ?, ?, ?, M]
  ): Either[String, Job[?, ?, ?, ?, ?, ?, ?, ?, M]] =
    for
      job <- model.job(name).toRight(s"The event model ${model.name} has no job $name")
      _ <- history.traverse_(event => Decode.eventType(model.events, event.eventType, event.version))
      _ <- job.lookup.readModel.projection.key(when.key)
      _ <- DateTime.print(when.at)
      command = issued(job)
      _ <- when.supplied.keys.toList.traverse_ : name =>
        Either.cond(command.supplies.exists(_._1 == name), (), s"${command.name} is supplied no $name")
    yield job

  /** `outcome` at the level of names, as [[Reaction.reaches]] judges it. */
  private def ending(outcome: Outcome.Reacted): Reaction.Ending = outcome match
    case Outcome.Issued(request, events)          => Reaction.Ending.Issued(request.isDefined, events.map(_.eventType))
    case Outcome.Dropped(request, rejection, _)   => Reaction.Ending.Dropped(request.isDefined, rejection)
    case Outcome.Undropped(request, rejection, _) => Reaction.Ending.Undropped(request.isDefined, rejection)
    case Outcome.Called(_)                        => Reaction.Ending.Called
    case Outcome.Unanswered(_)                    => Reaction.Ending.Unanswered
    case Outcome.Skipped(request)                 => Reaction.Ending.Skipped(request.isDefined)
    case Outcome.Idle                             => Reaction.Ending.Idle

  /** The read model of `model` that `scenario` is tied to, once every name the scenario holds resolves. */
  def read[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.Read
  ): Either[String, ReadModel[?, ?, ?, ?, M]] =
    for
      readModel <- model
        .readModel(scenario.readModel)
        .toRight(s"The event model ${model.name} has no read model ${scenario.readModel}")
      _ <- scenario.history.traverse_(event => Decode.eventType(model.events, event.eventType, event.version))
      _ <- scenario.expected match
        case Outcome.Fetched(key, _)                => readModel.projection.key(key).void
        case Outcome.Found(name, arguments, _)      => finding(readModel, name, arguments).void
        case Outcome.Counted(name, arguments, _)    => lookup(readModel, name, arguments).void
        case Outcome.CountedPer(name, arguments, _) => counting(readModel, name, arguments).void
    yield readModel

  /** The lookup of `readModel` named `name`, if each of its filters reads one of `arguments`. */
  def lookup[N <: String, S, K](
      readModel: ReadModel[N, S, K, ?, ?],
      name: String,
      arguments: List[io.circe.Json]
  ): Either[String, Lookup[N, K, S, ?, ?]] =
    for
      lookup <- readModel.lookups.find(_.name == name).toRight(s"The read model ${readModel.name} has no lookup $name")
      _ <- Either.cond(
        arguments.sizeIs == lookup.filters.size,
        (),
        s"The lookup $name takes ${lookup.filters.size} arguments, not ${arguments.size}"
      )
      _ <- lookup.filters
        .zip(arguments)
        .traverse_((filter, argument) => Decode(filter.argument, argument, s"argument of $name"))
    yield lookup

  /** [[lookup]], if it answers with rows. */
  def finding[N <: String, S, K](
      readModel: ReadModel[N, S, K, ?, ?],
      name: String,
      arguments: List[io.circe.Json]
  ): Either[String, Lookup[N, K, S, ?, ?]] =
    lookup(readModel, name, arguments).filterOrElse(
      _.counting.isEmpty,
      s"The lookup $name answers with counts, not with rows"
    )

  /** [[lookup]], if it answers with counts, and what it counts its rows by. */
  def counting[N <: String, S, K](
      readModel: ReadModel[N, S, K, ?, ?],
      name: String,
      arguments: List[io.circe.Json]
  ): Either[String, (Lookup[N, K, S, ?, ?], Lookup.Counting[?, ?, ?])] =
    lookup(readModel, name, arguments).flatMap: lookup =>
      lookup.counting.tupleLeft(lookup).toRight(s"The lookup $name answers with rows, not with counts")

  /** The event type of `model` that `scenario` is tied to, if it has the version the scenario's data is stored in. */
  def decode(model: EventModel[?, ?, ?, ?, ?, ?, ?, ?], scenario: Scenario.Decode): Either[String, EventType[?, ?, ?]] =
    Decode.eventType(model.events, scenario.stored.eventType, scenario.stored.version)

  /** The command of `model` that `scenario` is tied to, once every name the scenario holds resolves, if it is given the
    * schemas that the scenario's input and reply are read and written through.
    */
  def command[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.Command
  ): Either[String, Command.WithSchemas[?, ?, ?, ?, ?, ?, ?, M]] =
    for
      declared <- model
        .command(scenario.command)
        .toRight(s"The event model ${model.name} has no command ${scenario.command}")
      command <- declared match
        case command: Command.WithSchemas[?, ?, ?, ?, ?, ?, ?, M] => Right(command)
        case _                                                    =>
          Left(s"${declared.name} isn't given the schemas of its input and its reply, so it has no scenarios")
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
