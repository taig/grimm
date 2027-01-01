package io.taig.grimm

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.syntax.all.*

import scala.NamedTuple.AnyNamedTuple

/** What one step of an automation led to for one event, or one attempt of a job for one row, with the request `Q` it
  * made of its port and what the runner's `execute` accepted its command with, `R`. Every reaction after the port was
  * called holds the request. An event or a row whose reaction is [[Unanswered]] or [[Undropped]] failed, and is tried
  * again later.
  */
enum Reaction[+Q, +R]:
  /** The event doesn't trigger the automation, or the row isn't there or isn't due, so the job took none. */
  case Idle

  /** It built no request, or no input after the call that made `request`. */
  case Skipped(request: Option[Q])

  /** It called its port with `request` and issues no command. */
  case Called(request: Q)

  /** The port didn't answer `request`: answering it raised `cause`. */
  case Unanswered(request: Q, cause: Throwable)

  /** Its command was accepted, with `accepted`, after the call that made `request`, if it calls a port. */
  case Issued(request: Option[Q], accepted: R)

  /** Its command was `rejected` for a reason it drops, so it moves on past the event. */
  case Dropped(request: Option[Q], rejected: Rejected[String])

  /** Its command was `rejected` for a reason it doesn't drop, so the event failed. */
  case Undropped(request: Option[Q], rejected: Rejected[String])

  /** This reaction at the level of names, with `emitted` naming the event types of the events its command was accepted
    * with.
    */
  def ending(emitted: R => List[String]): Reaction.Ending = this match
    case Reaction.Idle                       => Reaction.Ending.Idle
    case Reaction.Skipped(request)           => Reaction.Ending.Skipped(requested = request.isDefined)
    case Reaction.Called(_)                  => Reaction.Ending.Called
    case Reaction.Unanswered(_, _)           => Reaction.Ending.Unanswered
    case Reaction.Issued(request, accepted)  => Reaction.Ending.Issued(request.isDefined, emitted(accepted))
    case Reaction.Dropped(request, rejected) =>
      Reaction.Ending.Dropped(request.isDefined, rejected.rejection.name)
    case Reaction.Undropped(request, rejected) =>
      Reaction.Ending.Undropped(request.isDefined, rejected.rejection.name)

object Reaction:
  /** What a step for `X`, an automation's event or a job's row, calls: the `port`, with the request `request` builds
    * from it and the state `S`, or `None` to skip it. The request is of the port's request type, which the typed
    * declaration checked.
    */
  final class Call[X, S] private[grimm] (
      val port: Port[?, ?, ?],
      private[grimm] val request: (X, S) => Option[Any]
  )

  /** What a step for `X`, an automation's event or a job's row, issues: the `command`, with the input `input` builds
    * from it, the state `S` and the port's response, `()` if it called none, or `None` to skip it, the rejections it
    * `drops`, and the `metadata` it issues it with.
    */
  final class Issue[X, S, I, E <: String, Sup <: AnyNamedTuple, M] private[grimm] (
      val command: Command[?, I, ?, ?, E, ?, Sup, M],
      private[grimm] val input: (X, S, Any) => Option[I],
      val drops: List[Rejection[?]],
      private[grimm] val metadata: X => M
  ):
    /** Whether the step drops what the command was `rejected` for. */
    private[grimm] def dropping(rejected: Rejected[String]): Boolean =
      drops.exists(_.name == rejected.rejection.name)

  /** A reaction at the level of names, which is all an event model states about what an automation or a job can lead
    * to: whether it made a request of its port, the names of the event types its command emitted, and the name of the
    * rejection its command ended in.
    */
  enum Ending:
    case Idle
    case Skipped(requested: Boolean)
    case Called
    case Unanswered
    case Issued(requested: Boolean, emitted: List[String])
    case Dropped(requested: Boolean, rejection: String)
    case Undropped(requested: Boolean, rejection: String)

  /** Whether `automation` of `model` can lead to `ending`, or why not:
    *
    *   - a request only if it calls a port, and always one if it calls its port before it issues its command;
    *   - a command's ending only if it issues one, and a call that ends it only if it doesn't;
    *   - issued events only of its command's emitted event types;
    *   - dropped only among what it drops, of its command's rejections;
    *   - undropped only among its command's rejections, those of the constraints guarding it included, that it doesn't
    *     drop.
    *
    * Every reaction [[step]] returns for `automation` has an ending this accepts.
    */
  def reaches[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      automation: Automation[?, ?, ?, ?, ?, ?, ?, ?, M]
  )(ending: Ending): Either[String, Unit] =
    reaching(model, automation.name, automation.port, automation.command, automation.dropped)(ending)

  /** Whether an attempt of `job` of `model` can lead to `ending`, or why not, as an automation that issues a command
    * can. So it never leads to [[Ending.Called]], as a job always goes on to issue its command.
    *
    * Every reaction that an attempt of `job` returns has an ending this accepts.
    */
  def reaches[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      job: Job[?, ?, ?, ?, ?, ?, ?, ?, M]
  )(ending: Ending): Either[String, Unit] = reaching(model, job.name, job.port, Some(job.command), job.dropped)(ending)

  /** Whether giving a row up, `job` of `model` can lead to `ending`, or why not: to what its last command can end in,
    * or to none as the row isn't due. It never skips the row, and never makes a request.
    *
    * Every reaction [[givingUp]] returns for `job` has an ending this accepts.
    */
  def reachesGivingUp[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      job: Job[?, ?, ?, ?, ?, ?, ?, ?, M]
  )(ending: Ending): Either[String, Unit] =
    val calls = Left(s"${job.name} gives a row up without calling a port")
    ending match
      case Ending.Called | Ending.Unanswered | Ending.Skipped(true) | Ending.Issued(true, _) | Ending.Dropped(true, _) |
          Ending.Undropped(true, _) =>
        calls
      case Ending.Skipped(false) =>
        Left(s"${job.name} gives a row up with ${job.lastCommand.name}, so it never skips it")
      case Ending.Idle | Ending.Issued(false, _) | Ending.Dropped(false, _) | Ending.Undropped(false, _) =>
        reaching(model, job.name, port = None, Some(job.lastCommand), job.dropped)(ending)

  /** Whether the declaration named `name`, which calls `port` and issues `command`, if any, and drops the rejections
    * named `dropped`, can lead to `ending`.
    */
  private def reaching[M](
      model: EventModel[?, ?, ?, ?, ?, ?, ?, M],
      name: String,
      port: Option[Port[?, ?, ?]],
      issued: Option[Command[?, ?, ?, ?, ?, ?, ?, M]],
      dropped: List[String]
  )(ending: Ending): Either[String, Unit] =
    /** Whether it made a request of its port only if it calls one, and before it issued its command if so. */
    def requesting(requested: Boolean, issued: Boolean): Either[String, Unit] = (requested, port) match
      case (true, None)                  => Left(s"$name calls no port, so it makes no request")
      case (false, Some(port)) if issued => Left(s"$name calls ${port.name} before it issues its command")
      case _                             => Right(())
    val command = issued.toRight(s"$name issues no command")

    /** Whether `command` can end in the rejection named `rejection`. */
    def rejecting(command: Command[?, ?, ?, ?, ?, ?, ?, M], rejection: String): Either[String, Unit] =
      Either.cond(
        model.rejections(command).exists(_.name == rejection),
        (),
        s"${command.name} has no rejection $rejection"
      )
    ending match
      case Ending.Issued(requested, emitted) =>
        for
          command <- command
          _ <- requesting(requested, issued = true)
          _ <- emitted.traverse_ : eventType =>
            Either.cond(command.emits.exists(_.name == eventType), (), s"${command.name} doesn't emit $eventType")
        yield ()
      case Ending.Dropped(requested, rejection) =>
        for
          command <- command
          _ <- requesting(requested, issued = true)
          _ <- Either.cond(dropped.contains(rejection), (), s"$name doesn't drop $rejection")
          _ <- rejecting(command, rejection)
        yield ()
      case Ending.Undropped(requested, rejection) =>
        for
          command <- command
          _ <- requesting(requested, issued = true)
          _ <- rejecting(command, rejection)
          _ <- Either.cond(!dropped.contains(rejection), (), s"$name drops $rejection, so it never fails on it")
        yield ()
      case Ending.Called =>
        for
          _ <- requesting(requested = true, issued = false)
          _ <- issued.map(command => s"$name issues ${command.name} after it calls its port").toLeft(())
        yield ()
      case Ending.Unanswered         => requesting(requested = true, issued = false)
      case Ending.Skipped(requested) =>
        for
          _ <- requesting(requested, issued = false)
          // What calls its port and issues no command has nothing left to skip once it called it
          _ <- Either.cond(
            !requested || issued.isDefined,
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
      execute: (Command[?, I, ?, ?, E, ?, Sup, M], I, M) => F[Either[Rejected[String], R]]
  )(using F: MonadThrow[F]): F[Reaction[Any, R]] =
    if !automation.trigger.matches(event.eventType, event.tags) then F.pure(Idle)
    else
      // What triggers the automation is an event of one of its event types, whose data is `A`
      @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
      val trigger = event.asInstanceOf[Event[A, M]]
      reacting(automation.name, event.position, trigger)(automation.model, trigger.data)(
        automation.call,
        automation.issue
      )(read, answer, execute)

  /** One attempt of `job` at the row it took, `taken`. It does for the row what an automation's step does for an event
    * that triggers it, in the same order and with the same dependencies, and goes on to its command once its port
    * answered, so it never ends in [[Called]]. A runner that found no row to take has no step to run, and is [[Idle]].
    *
    * `execute` is asked for the outcome of the job's first command. What the job's declared functions or its decision
    * model throw is raised as [[Unreactable]] at the position of the last event in the row.
    */
  def step[F[_], K, S, E <: String, Sup <: AnyNamedTuple, M, R](
      job: Job[?, K, S, ?, E, Sup, ?, ?, M],
      taken: Job.Taken[K, S]
  )(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]],
      answer: Any => F[Any],
      execute: [I] => (Command[?, I, ?, ?, E, ?, Sup, M], I, M) => F[Either[Rejected[String], R]]
  )(using F: MonadThrow[F]): F[Reaction[Any, R]] =
    val work = job.work
    reacting(job.name, taken.position, taken.row)(work.model, taken.row)(work.call, Some(work.issue))(
      read,
      answer,
      execute(_, _, _)
    )

  /** Gives up the row that `job` took, `taken`, once its last attempt failed. It reads the job's decision model as an
    * attempt does, then issues the job's last command without calling the port, so it ends in [[Issued]], [[Dropped]]
    * or [[Undropped]], with no request.
    */
  def givingUp[F[_], K, S, E <: String, Sup <: AnyNamedTuple, M, R](
      job: Job[?, K, S, ?, ?, ?, E, Sup, M],
      taken: Job.Taken[K, S]
  )(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]],
      execute: [I] => (Command[?, I, ?, ?, E, ?, Sup, M], I, M) => F[Either[Rejected[String], R]]
  )(using F: MonadThrow[F]): F[Reaction[Any, R]] =
    val work = job.work
    reacting(job.name, taken.position, taken.row)(work.model, taken.row)(call = None, Some(work.lastIssue))(
      read,
      // Without a call there is no request to answer
      answer = F.pure,
      execute(_, _, _)
    )

  /** One step of the declaration named `name` for `subject`, an event at `position` or a row whose last event is: reads
    * `model` bound to `input`, makes its `call` and issues its `issue`, each if it has one, as [[step]] says.
    */
  private def reacting[F[_], X, B, S, I, E <: String, Sup <: AnyNamedTuple, M, R](
      name: String,
      position: Position,
      subject: X
  )(model: Option[DecisionModel.Bound[B, ?, S, M]], input: B)(
      call: Option[Call[X, S]],
      issue: Option[Issue[X, S, I, E, Sup, M]]
  )(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]],
      answer: Any => F[Any],
      execute: (Command[?, I, ?, ?, E, ?, Sup, M], I, M) => F[Either[Rejected[String], R]]
  )(using F: MonadThrow[F]): F[Reaction[Any, R]] =
    val evaluate: Interpreter.Evaluation[F] = [Y] =>
      (value: () => Y) => F.fromEither(Either.catchNonFatal(value()).leftMap(Unreactable(name, position)(_)))

    /** Issues the command, if there is one to issue, after the call that made `request` was answered with `response`.
      */
    def issuing(state: S, request: Option[Any], response: Any): F[Reaction[Any, R]] = issue match
      // What issues no command calls a port, so this one called it
      case None        => F.pure(request.fold(Skipped(request = None))(Called(_)))
      case Some(issue) =>
        evaluate(() => issue.input(subject, state, response)).flatMap:
          case None        => F.pure(Skipped(request))
          case Some(input) =>
            evaluate(() => issue.metadata(subject))
              .flatMap(execute(issue.command, input, _))
              .map:
                case Right(accepted) => Issued(request, accepted)
                case Left(rejected)  =>
                  if issue.dropping(rejected) then Dropped(request, rejected) else Undropped(request, rejected)

    Interpreter
      .react(model, input)(read)(evaluate)
      .flatMap: state =>
        call match
          case None       => issuing(state, request = None, response = ())
          case Some(call) =>
            evaluate(() => call.request(subject, state)).flatMap:
              case None          => F.pure(Skipped(request = None))
              case Some(request) =>
                // A port that throws before it gets to raise didn't answer either
                F.catchNonFatal(answer(request))
                  .flatten
                  .attempt
                  .flatMap:
                    case Left(cause)     => F.pure(Unanswered(request, cause))
                    case Right(response) => issuing(state, Some(request), response)
