package io.taig.grimm

import cats.Id
import cats.Monad
import cats.data.NonEmptyList
import cats.syntax.all.*

import scala.NamedTuple.AnyNamedTuple

/** The pure interpreter: from a command's input, supplied values and metadata, and a way to read events up to one head,
  * it binds the decision model, routes each event only to the reads whose own query item it matches, folds, decides,
  * then guards the event model's constraints on what the decision emits.
  *
  * The store's runtime runs [[execute]] over its backend, and a scenario runs [[decide]] over a plain list of events,
  * so tests and production share one path.
  */
object Interpreter:
  /** An accepted decision, with the condition its events are appended on: every query item the decision model and the
    * constraint guard select once they have read up to the head, unless the model's items already cover a guard's.
    */
  final case class Decision[+E <: String, +Rep](accept: Accept[E, Rep], condition: Option[Query])

  /** Decides `command` of `model` over `events`, a plain list in position order, and guards the model's constraints.
    */
  def decide[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?], I, Rep, S, E <: String, Rej <: Rejected[
    String
  ], Sup <: AnyNamedTuple, M](
      model: X
  )(command: Command[?, I, Rep, S, E, Rej, Sup, M])(
      input: I,
      supplied: Sup,
      metadata: M,
      events: Iterable[Event[Any, M]]
  ): Either[Rej | EventModel.Refusals[X, E], Accept[E, Rep]] =
    execute[Id, X, I, Rep, S, E, Rej, Sup, M](model)(command)(input, supplied, metadata)(from(events))(pure)
      .map(_.accept)

  /** Decides `command` of `model` and guards the model's constraints, reading every event through `read`, which selects
    * the events any of the items it is given selects, all up to one head and in position order.
    *
    * It reads the decision model's query, step by step as far as it reaches, and decides. If it accepts, the guard
    * reads the holders of every value the decision can take out of a constraint's bound, except what the model already
    * read, at the same head.
    *
    * Folding, deciding and guarding, the declarations' own work, run through `evaluate`, so that `F` can raise what
    * they throw. A decision that returns an event of another event type than the event set's one of its name throws a
    * [[ForeignEvent]], before anything reads the event's data.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def execute[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?], I, Rep, S, E <: String, Rej <: Rejected[
    String
  ], Sup <: AnyNamedTuple, M](
      model: X
  )(command: Command[?, I, Rep, S, E, Rej, Sup, M])(input: I, supplied: Sup, metadata: M)(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]]
  )(evaluate: Evaluation[F])(using F: Monad[F]): F[Either[Rej | EventModel.Refusals[X, E], Decision[E, Rep]]] =
    def decide(state: S): Either[Rej, (Accept[E, Rep], Fold[M, List[(Guard.Checked, Vector[Constraint.Holding])]])] =
      command
        .decide(input, state, supplied, metadata)
        .map: accept =>
          model.events.foreign(accept.events).foreach(foreign => throw foreign)
          (accept, Guard.holders[M](Guard.targets(model.constraints, accept.events)))
    for
      fold <- evaluate(() => start(command, input))
      decided <- settle(fold, read, evaluate)
      decision <- evaluate(() => decide(decided.fold.state))
      result <- decision match
        case Left(rejection)          => F.pure(Left(rejection))
        case Right((accept, holders)) =>
          settle(holders, beyond(decided, read), evaluate).flatMap: guarded =>
            evaluate[Either[Rej | EventModel.Refusals[X, E], Decision[E, Rep]]]: () =>
              // A fold's last items select what it decided on: a holder's releases matter while it holds the value
              val model = decided.fold.items
              val condition = model ++ guarded.fold.items.filterNot(item => model.exists(_.covers(item)))
              Guard
                .check(guarded.fold.state, accept.events)
                .leftMap(refused[X, E])
                .as(Decision(accept, NonEmptyList.fromList(condition.distinct).map(Query.Items(_))))
    yield result

  /** The state that an automation reacts to an event with, or a job to a row: it reads `model`, if it has any, bound to
    * `input`, the event's data or the row, through `read`, step by step as far as it reaches, unguarded. The port it
    * calls and the command it issues build their request and input from this state, and the command guards again.
    *
    * Binding the model to the input, folding the events and assembling the state is the model's own work, which runs
    * through `evaluate`, so that what it throws is told apart from what `read` raises.
    */
  private[grimm] def react[F[_], B, S, M](model: Option[DecisionModel.Bound[B, ?, S, M]], input: B)(
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]]
  )(evaluate: Evaluation[F])(using F: Monad[F]): F[S] =
    evaluate(() => start(model, input))
      .flatMap(settle(_, read, evaluate))
      .flatMap(settled => evaluate(() => settled.fold.state))

  /** How a declaration's own work, a pure computation that may throw, is run in `F`. */
  type Evaluation[F[_]] = [X] => (() => X) => F[X]

  /** Runs a declaration's own work as it is, so that what it throws escapes as it would without `F`. */
  private[grimm] def pure[F[_]](using F: Monad[F]): Evaluation[F] = [X] => (value: () => X) => F.pure(value())

  /** The state of the command's decision model after `events`, a plain list in position order. */
  def state[I, S, M](command: Command[?, I, ?, S, ?, ?, ?, M])(input: I, events: Iterable[Event[Any, M]]): S =
    settle[Id, M, S](start(command, input), from(events), pure).fold.state

  /** The query the command's decision model starts reading with for `input`. A further step selects more once the steps
    * before it are read, and a read of a constraint's holders once it has read who claimed the value.
    */
  def query[I](command: Command[?, I, ?, ?, ?, ?, ?, ?])(input: I): Option[Query] =
    NonEmptyList.fromList(start(command, input).unread(read = Nil)).map(Query.Items(_))

  /** A fold settled at one head: stepped through every event its items select, once those items stopped growing, with
    * the items it `read` and the `events` they selected, in position order. It may have read more than its items select
    * in the end, such as the releases by a holder that has lost the value since.
    */
  final private case class Settled[M, S](fold: Fold[M, S], read: List[QueryItem], events: List[Event[Any, M]])

  /** Reads what `start` selects, then what it selects after those events, until it selects nothing new. Each round
    * folds from the start again, so the events of every round are stepped through in position order. The fold's own
    * work runs through `evaluate`.
    */
  private def settle[F[_], M, S](
      start: Fold[M, S],
      read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]],
      evaluate: Evaluation[F]
  )(using F: Monad[F]): F[Settled[M, S]] =
    F.tailRecM(Settled(start, read = Nil, events = Nil)): settled =>
      evaluate(() => NonEmptyList.fromList(settled.fold.unread(settled.read))).flatMap:
        case None          => F.pure(Right(settled))
        case Some(missing) =>
          read(missing).flatMap: more =>
            evaluate[Either[Settled[M, S], Settled[M, S]]]: () =>
              val events = (settled.events ++ more).distinctBy(_.position).sortBy(_.position)
              Left(Settled(events.foldLeft(start)(_.step(_)), settled.read ++ missing.toList, events))

  /** Reads through `read` only the items none of the items `decided` read covers. The events of those it covers are
    * among the ones `decided` holds already.
    */
  private def beyond[F[_], M](decided: Settled[M, ?], read: NonEmptyList[QueryItem] => F[List[Event[Any, M]]])(
      items: NonEmptyList[QueryItem]
  )(using F: Monad[F]): F[List[Event[Any, M]]] =
    val (inside, outside) = items.toList.partition(covered(decided))
    val known = decided.events.filter(event => inside.exists(_.matches(event.eventType, event.tags)))
    NonEmptyList.fromList(outside).fold(F.pure(known))(read(_).map(known ++ _))

  private def covered(decided: Settled[?, ?])(item: QueryItem): Boolean = decided.read.exists(_.covers(item))

  /** Reads from a plain list of events. */
  private def from[M](events: Iterable[Event[Any, M]])(items: NonEmptyList[QueryItem]): Id[List[Event[Any, M]]] =
    events.filter(event => items.exists(_.matches(event.eventType, event.tags))).toList

  private def start[I, S, M](command: Command[?, I, ?, S, ?, ?, ?, M], input: I): Fold[M, S] =
    start(command.model, input)

  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def start[I, S, M](model: Option[DecisionModel.Bound[I, ?, S, M]], input: I): Fold[M, S] =
    model match
      case Some(model) => model.start(input)
      // A reader of no model is given the empty named tuple
      case None => Fold.Many(Nil, _ => EmptyTuple.asInstanceOf[S])

  /** A constraint's rejection, which the guard only returns for a constraint of the model on an event the command emits
    * that can break its bound, so it is one of the refusals `X` gives the command's emitted event types `E`.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def refused[X, E](rejection: Rejected[String]): EventModel.Refusals[X, E] =
    rejection.asInstanceOf[EventModel.Refusals[X, E]]
