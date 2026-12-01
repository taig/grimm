package io.taig.grimm.scenario

import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.EventModel
import io.taig.grimm.EventType
import io.taig.grimm.Lookup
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
  def apply(model: EventModel[?, ?, ?, ?, ?, ?, ?], scenario: Scenario): Either[String, Unit] = scenario match
    case scenario: Scenario.Command  => command(model, scenario).void
    case scenario: Scenario.Decode   => decode(model, scenario).void
    case scenario: Scenario.Read     => read(model, scenario).void
    case scenario: Scenario.Reaction => reaction(model, scenario).void

  /** The automation of `model` that `scenario` is tied to, once every name the scenario holds resolves: the event that
    * triggers it is of a type it is triggered by, the values it supplies are its command's, it has a port table only if
    * it calls a port, and the outcome it is expected to lead to is one it can: a request only if it calls a port, and
    * always one if it calls a port before it issued its command, a command's outcome only if it issues one, what it
    * drops among what it drops, and what it stops at among what it doesn't.
    */
  def reaction[M](
      model: EventModel[?, ?, ?, ?, ?, ?, M],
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
      _ <- expected(model, automation, scenario.expected)
    yield automation

  /** Whether `automation` can lead to `outcome`. */
  private def expected[M](
      model: EventModel[?, ?, ?, ?, ?, ?, M],
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, M],
      outcome: Outcome.Reacted
  ): Either[String, Unit] =
    val name = automation.name

    /** Whether the automation made `request` of its port only if it calls one, and before it issued its command if so.
      */
    def requested(request: Option[io.circe.Json], issued: Boolean): Either[String, Unit] =
      (request, automation.port) match
        case (Some(_), None)              => Left(s"$name calls no port, so it makes no request")
        case (None, Some(port)) if issued => Left(s"$name calls ${port.name} before it issues its command")
        case _                            => Right(())
    def command = automation.command.toRight(s"$name issues no command")
    outcome match
      case Outcome.Issued(request, events) =>
        for
          command <- command
          _ <- requested(request, issued = true)
          _ <- events.traverse_ : event =>
            Either.cond(
              command.emits.exists(_.name == event.eventType),
              (),
              s"${command.name} doesn't emit ${event.eventType}"
            )
        yield ()
      case Outcome.Dropped(request, rejection, _) =>
        for
          _ <- command
          _ <- requested(request, issued = true)
          _ <- Either.cond(automation.dropped.contains(rejection), (), s"$name doesn't drop $rejection")
        yield ()
      case Outcome.Undropped(request, rejection, _) =>
        for
          command <- command
          _ <- requested(request, issued = true)
          _ <- Either.cond(
            model.rejections(command).exists(_.name == rejection),
            (),
            s"${command.name} has no rejection $rejection"
          )
          _ <- Either.cond(
            !automation.dropped.contains(rejection),
            (),
            s"$name drops $rejection, so it never stops at it"
          )
        yield ()
      case Outcome.Called(request) =>
        for
          _ <- requested(Some(request), issued = false)
          _ <- automation.command.map(command => s"$name issues ${command.name} after it calls its port").toLeft(())
        yield ()
      case Outcome.Unanswered(request) => requested(Some(request), issued = false)
      case Outcome.Skipped(request)    =>
        for
          _ <- requested(request, issued = false)
          // What calls its port and issues no command has nothing left to skip once it called it
          _ <- Either.cond(
            request.isEmpty || automation.command.isDefined,
            (),
            s"$name issues no command, so it skips only before it calls its port"
          )
        yield ()
      case Outcome.Idle => Right(())

  /** The read model of `model` that `scenario` is tied to, once every name the scenario holds resolves. */
  def read[M](
      model: EventModel[?, ?, ?, ?, ?, ?, M],
      scenario: Scenario.Read
  ): Either[String, ReadModel[?, ?, ?, ?, M, ?]] =
    for
      readModel <- model
        .readModel(scenario.readModel)
        .toRight(s"The event model ${model.name} has no read model ${scenario.readModel}")
      _ <- scenario.history.traverse_(event => Decode.eventType(model.events, event.eventType, event.version))
      _ <- scenario.expected match
        case Outcome.Fetched(key, _)           => readModel.projection.key(key).void
        case Outcome.Found(name, arguments, _) => lookup(readModel, name, arguments).void
    yield readModel

  /** The lookup of `readModel` named `name`, if each of its filters reads one of `arguments`. */
  def lookup[N <: String, S, K](
      readModel: ReadModel[N, S, K, ?, ?, ?],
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

  /** The event type of `model` that `scenario` is tied to, if it has the version the scenario's data is stored in. */
  def decode(model: EventModel[?, ?, ?, ?, ?, ?, ?], scenario: Scenario.Decode): Either[String, EventType[?, ?, ?]] =
    Decode.eventType(model.events, scenario.stored.eventType, scenario.stored.version)

  /** The command of `model` that `scenario` is tied to, once every name the scenario holds resolves. */
  def command[M](
      model: EventModel[?, ?, ?, ?, ?, ?, M],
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
