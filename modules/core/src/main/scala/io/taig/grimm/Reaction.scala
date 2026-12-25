package io.taig.grimm

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.syntax.all.*

import scala.NamedTuple.AnyNamedTuple

/** What one step of an automation led to for one event, with the request `Q` it made of its port and what the runner's
  * `execute` accepted its command with, `R`. Every reaction after the port was called holds the request. [[Unanswered]]
  * and [[Undropped]] stop the automation at the event.
  */
enum Reaction[+Q, +R]:
  /** Nothing triggers the automation. */
  case Idle

  /** It built no request, or no input after the call that made `request`. */
  case Skipped(request: Option[Q])

  /** It called its port with `request` and issues no command. */
  case Called(request: Q)

  /** The port didn't answer `request`: answering it raised `cause`. */
  case Unanswered(request: Q, cause: Throwable)

  /** Its command was accepted, with `accepted`, after the call that made `request`, if it calls a port. */
  case Issued(request: Option[Q], accepted: R)

  /** Its command ended in `outcome`, which it drops, so it moves on past the event. */
  case Dropped(request: Option[Q], outcome: Rejected[String] | Conflict)

  /** Its command ended in `outcome`, which it doesn't drop, so it stops at the event. */
  case Undropped(request: Option[Q], outcome: Rejected[String] | Conflict)

  /** Whether this reaction stops the automation at the event, until the event succeeds. */
  def stops: Boolean = this match
    case Reaction.Unanswered(_, _) | Reaction.Undropped(_, _) => true
    case _                                                    => false

  /** This reaction at the level of names, with `emitted` naming the event types of the events its command was accepted
    * with.
    */
  def ending(emitted: R => List[String]): Reaction.Ending = this match
    case Reaction.Idle                        => Reaction.Ending.Idle
    case Reaction.Skipped(request)            => Reaction.Ending.Skipped(requested = request.isDefined)
    case Reaction.Called(_)                   => Reaction.Ending.Called
    case Reaction.Unanswered(_, _)            => Reaction.Ending.Unanswered
    case Reaction.Issued(request, accepted)   => Reaction.Ending.Issued(request.isDefined, emitted(accepted))
    case Reaction.Dropped(request, outcome)   => Reaction.Ending.Dropped(request.isDefined, Automation.named(outcome))
    case Reaction.Undropped(request, outcome) =>
      Reaction.Ending.Undropped(request.isDefined, Automation.named(outcome))

object Reaction:
  /** A reaction at the level of names, which is all an event model states about what an automation can lead to: whether
    * it made a request of its port, the names of the event types its command emitted, and the name of what its command
    * ended in, a rejection's or `Conflict`.
    */
  enum Ending:
    case Idle
    case Skipped(requested: Boolean)
    case Called
    case Unanswered
    case Issued(requested: Boolean, emitted: List[String])
    case Dropped(requested: Boolean, outcome: String)
    case Undropped(requested: Boolean, outcome: String)

  /** Whether `automation` of `model` can lead to `ending`, or why not:
    *
    *   - a request only if it calls a port, and always one if it calls its port before it issues its command;
    *   - a command's ending only if it issues one, and a call that ends it only if it doesn't;
    *   - issued events only of its command's emitted event types;
    *   - dropped only among what it drops;
    *   - undropped only among its command's rejections, those of the constraints guarding it included, and a conflict,
    *     that it doesn't drop.
    *
    * Every reaction [[step]] returns for `automation` has an ending this accepts.
    */
  def reaches(
      model: EventModel[?, ?, ?, ?, ?, ?, ?],
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, ?]
  )(ending: Ending): Either[String, Unit] =
    val name = automation.name

    /** Whether the automation made a request of its port only if it calls one, and before it issued its command if so.
      */
    def requesting(requested: Boolean, issued: Boolean): Either[String, Unit] = (requested, automation.port) match
      case (true, None)                  => Left(s"$name calls no port, so it makes no request")
      case (false, Some(port)) if issued => Left(s"$name calls ${port.name} before it issues its command")
      case _                             => Right(())
    val command = automation.command.toRight(s"$name issues no command")
    ending match
      case Ending.Issued(requested, emitted) =>
        for
          command <- command
          _ <- requesting(requested, issued = true)
          _ <- emitted.traverse_ : eventType =>
            Either.cond(command.emits.exists(_.name == eventType), (), s"${command.name} doesn't emit $eventType")
        yield ()
      case Ending.Dropped(requested, outcome) =>
        for
          _ <- command
          _ <- requesting(requested, issued = true)
          _ <- Either.cond(automation.dropped.contains(outcome), (), s"$name doesn't drop $outcome")
        yield ()
      case Ending.Undropped(requested, outcome) =>
        for
          command <- command
          _ <- requesting(requested, issued = true)
          // A conflict is what any command can end in, so any automation that doesn't drop it stops at it
          _ <- Either.cond(
            outcome == Automation.conflict || model.rejections(command).exists(_.name == outcome),
            (),
            s"${command.name} has no rejection $outcome"
          )
          _ <- Either.cond(!automation.dropped.contains(outcome), (), s"$name drops $outcome, so it never stops at it")
        yield ()
      case Ending.Called =>
        for
          _ <- requesting(requested = true, issued = false)
          _ <- automation.command.map(command => s"$name issues ${command.name} after it calls its port").toLeft(())
        yield ()
      case Ending.Unanswered         => requesting(requested = true, issued = false)
      case Ending.Skipped(requested) =>
        for
          _ <- requesting(requested, issued = false)
          // What calls its port and issues no command has nothing left to skip once it called it
          _ <- Either.cond(
            !requested || automation.command.isDefined,
            (),
            s"$name issues no command, so it skips only before it calls its port"
          )
        yield ()
      case Ending.Idle => Right(())

  /** One step of `automation` for `event`: [[Idle]] if the event doesn't trigger it, calling nothing. Else it reads its
    * decision model's state through `read`, unguarded, builds the port's request and calls `answer` with it, builds the
    * command's input and metadata, and calls `execute` with them, in that order, each at most once and none after a
    * skip.
    *
    *   - `read` selects the events any of the items it is given selects, up to one head the runner fixes, in position
    *     order.
    *   - `answer` is the port's response to a request. Anything it raises, or throws before it gets to raise, means the
    *     port didn't answer.
    *   - `execute` is the command's outcome for an input and metadata: the runner supplies the command's values in it,
    *     and decides it over a list or appends it.
    *
    * What the automation's declared functions or its decision model throw is raised as [[Unreactable]] at the event's
    * position. What `read` and `execute` raise passes through as it is.
    */
  def step[F[_], A, S, I, E <: String, Sup <: AnyNamedTuple, M, R](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      event: Event[Any, M]
  )(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]],
      answer: Any => F[Any],
      execute: (Command[?, I, ?, ?, E, ?, Sup, M], I, M) => F[Either[Rejected[String] | Conflict, R]]
  )(using F: MonadThrow[F]): F[Reaction[Any, R]] =
    if !automation.trigger.matches(event.eventType, event.tags) then F.pure(Idle)
    else
      val evaluate: Interpreter.Evaluation[F] = [X] =>
        (value: () => X) =>
          F.fromEither(Either.catchNonFatal(value()).leftMap(Unreactable(automation.name, event.position)(_)))
      // What triggers the automation is an event of one of its event types, whose data is `A`
      @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
      val trigger = event.asInstanceOf[Event[A, M]]

      /** Issues the command, if the automation issues one, after the call that made `request` was answered with
        * `response`.
        */
      def issuing(state: S, request: Option[Any], response: Any): F[Reaction[Any, R]] = automation.issue match
        // An automation calls a port, issues a command, or both, so this one called its port
        case None        => F.pure(request.fold(Skipped(request = None))(Called(_)))
        case Some(issue) =>
          evaluate(() => issue.input(trigger, state, response)).flatMap:
            case None        => F.pure(Skipped(request))
            case Some(input) =>
              evaluate(() => issue.metadata(trigger))
                .flatMap(execute(issue.command, input, _))
                .map:
                  case Right(accepted) => Issued(request, accepted)
                  case Left(outcome)   =>
                    if automation.dropping(outcome) then Dropped(request, outcome) else Undropped(request, outcome)

      Interpreter
        .react(automation)(trigger)(read)(evaluate)
        .flatMap: state =>
          automation.call match
            case None       => issuing(state, request = None, response = ())
            case Some(call) =>
              evaluate(() => call.request(trigger, state)).flatMap:
                case None          => F.pure(Skipped(request = None))
                case Some(request) =>
                  // A port that throws before it gets to raise didn't answer either
                  F.catchNonFatal(answer(request))
                    .flatten
                    .attempt
                    .flatMap:
                      case Left(cause)     => F.pure(Unanswered(request, cause))
                      case Right(response) => issuing(state, Some(request), response)
