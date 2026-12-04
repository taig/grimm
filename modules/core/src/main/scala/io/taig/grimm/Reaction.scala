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

object Reaction:
  /** One step of `automation` for `event`: [[Idle]] if the event doesn't trigger it, calling nothing. Else it reads its
    * decision model's state through `read`, unguarded, builds the port's request and calls `answer` with it, builds the
    * command's input and metadata, and calls `execute` with them, in that order, each at most once and none after a
    * skip.
    *
    *   - `read` selects the events any of the items it is given selects, up to one head the runner fixes, in position
    *     order.
    *   - `answer` is the port's response to a request. Anything it raises means the port didn't answer.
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
                  answer(request).attempt.flatMap:
                    case Left(cause)     => F.pure(Unanswered(request, cause))
                    case Right(response) => issuing(state, Some(request), response)
