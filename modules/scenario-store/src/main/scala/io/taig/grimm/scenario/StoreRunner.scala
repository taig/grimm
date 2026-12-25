package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.MonadCancelThrow
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Automation
import io.taig.grimm.Command
import io.taig.grimm.Cursor
import io.taig.grimm.EventModel
import io.taig.grimm.Lookup
import io.taig.grimm.Page
import io.taig.grimm.ReadModel
import io.taig.grimm.Rejected
import io.taig.grimm.Unreactable
import io.taig.grimm.store.Store

import scala.NamedTuple.AnyNamedTuple

/** The Store runner: runs a scenario through a whole store, each on a fresh one that `acquire` yields, so the codecs,
  * the backend's reads and appends, the registry of checkpoints and everything a store does on the way are part of what
  * it checks. Between the history and what a scenario observes, it catches every async read model up to the head, as
  * the runners would, so a scenario reads the same whatever the delivery.
  *
  * Like the Pure runner, it fails every run of an event model that [[EventModel#validate]] finds violations in, and it
  * observes the outcome as data, never asserting. Only a failure of the store itself is raised in `F`.
  */
final class StoreRunner[F[_], X <: EventModel[?, ?, ?, ?, ?, ?, ?]](model: X, acquire: Resource[F, Store[F, X]])(using
    F: MonadCancelThrow[F]
):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  /** Runs `scenario` on a fresh store and compares its outcome with the expected one. Decode scenarios need no store,
    * so the Pure runner runs them instead.
    */
  def run(scenario: Scenario.Command | Scenario.Read | Scenario.Reaction): F[Result] = violations match
    case Some(violations) => F.pure(Result.InvalidModel(violations))
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          Resolve.command(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), command(_, scenario))
        case scenario: Scenario.Read =>
          Resolve.read(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), read(_, scenario))
        case scenario: Scenario.Reaction =>
          Resolve.reaction(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), reaction(_, scenario))

  /** Seeds the history and settles every async read model to the head, then appends the trigger and takes exactly one
    * step of the automation on it, as [[io.taig.grimm.Reaction.step]] does, with the command's supplied values pinned,
    * and its port bound to a handler that answers from the scenario's port table, raising for a request the table
    * doesn't answer, as a port's failing handler does. What the automation throws is [[Result.Unreactable]]. What its
    * command throws fails the run as it is, as in a command scenario.
    */
  private def reaction[A, S, I, E <: String, Sup <: AnyNamedTuple, M](
      automation: Automation[?, ?, A, S, ?, I, E, Sup, M],
      scenario: Scenario.Reaction
  ): F[Result] =
    val decoded = for
      supplied <- automation.command.traverse(Decode.supplied(_, scenario.when.supplied))
      table <- automation.call.traverse(call => PortTable(call.port, scenario.when.portTable).map(call.port.name -> _))
    yield (supplied, table)
    decoded.fold(
      reason => F.pure(Result.Invalid(reason)),
      (supplied, table) =>
        val handlers: Store.Handlers[F] =
          table.toList.map((port, table) => port -> ((request: Any) => table.answer(request).liftTo[F])).toMap
        acquire
          .use: store =>
            store
              .seed(history(scenario.history))
              .flatMap(_.flatTraverse: _ =>
                store.settleReadModels *> store.react(automation, stored(scenario.when.event), handlers, supplied))
          .map(
            _.flatMap(
              Encode.reaction(_, automation, _.traverse(Encode.envelope(model.events, automation.metadata, _)))
            )
          )
          .map(compare(scenario.expected, _))
          .recover:
            case unreactable: Unreactable => Result.unreactable(unreactable)
    )

  /** Seeds the history and settles every async read model to the head, then fetches the row the scenario names, runs
    * its lookup, or counts the rows it matches. A paged lookup is read page by page, a row at a time, so every cursor
    * is followed. Its rows are compared in order if the lookup orders them, and as a set if it doesn't, as the elements
    * are that a lookup counts by.
    */
  private def read[S](readModel: ReadModel[?, S, ?, ?, ?, ?], scenario: Scenario.Read): F[Result] =
    /** Runs `answer` after the history and compares it with the expected outcome, both as `normal` leaves them. */
    def observe[O <: Outcome.Read](answer: Store[F, X] => F[O], normal: Outcome.Read => Outcome.Read): F[Result] =
      acquire
        .use(store =>
          store.seed(history(scenario.history)).flatMap(_.traverse(_ => store.settleReadModels *> answer(store)))
        )
        .map:
          case Left(reason)  => Result.Invalid(reason)
          case Right(actual) => compare(normal(scenario.expected), Right(normal(actual)))

    /** Runs `run` with what the scenario's lookup `resolved` to, unless it didn't. */
    def looked[A](resolved: Either[String, A])(run: A => F[Result]): F[Result] =
      resolved.fold(reason => F.pure(Result.Invalid(reason)), run)

    scenario.expected match
      case Outcome.Fetched(key, _) =>
        val fetched = (store: Store[F, X]) =>
          store.fetch(readModel, key).map(state => Outcome.Fetched(key, Encode(readModel.schema, state)))
        observe(fetched, identity)
      case Outcome.Found(name, arguments, _) =>
        looked(Resolve.finding(readModel, name, arguments)): lookup =>
          def found(states: List[S]): Outcome.Found =
            Outcome.Found(name, arguments, states.map(Encode(readModel.schema, _)))
          def pages(store: Store[F, X], after: Option[Cursor]): F[List[S]] =
            store
              .page(lookup, arguments, Page(size = 1, after))
              .flatMap: page =>
                val states = page.rows.map(_.state)
                page.next.fold(F.pure(states))(next => pages(store, Some(next)).map(states ++ _))
          val answer =
            if lookup.answer == Lookup.Answer.Pages then (store: Store[F, X]) => pages(store, after = None).map(found)
            else (store: Store[F, X]) => store.rows(lookup, arguments).map(rows => found(rows.map(_.state)))
          val normal: Outcome.Read => Outcome.Read =
            if lookup.orderings.nonEmpty then identity
            else
              case found: Outcome.Found => found.unordered
              case outcome              => outcome
          observe(answer, normal)
      case Outcome.Counted(name, arguments, _) =>
        looked(Resolve.lookup(readModel, name, arguments)): lookup =>
          observe(_.counted(lookup, arguments).map(Outcome.Counted(name, arguments, _)), identity)
      case Outcome.CountedPer(name, arguments, _) =>
        looked(Resolve.counting(readModel, name, arguments)):
          case (lookup, counting: Lookup.Counting[s, e, c]) =>
            val counted = (store: Store[F, X]) =>
              store
                .countedPer[e, c](lookup, counting, arguments)
                .map(counts => Outcome.CountedPer(name, arguments, Encode.counts(counting, counts)))
            observe(
              counted,
              {
                case counted: Outcome.CountedPer => counted.unordered
                case outcome                     => outcome
              }
            )

  /** The events of a scenario's history, stored as the scenario holds them, at their versions, so that the store reads
    * and upcasts them.
    */
  private def history(events: List[Given]): List[Store.Stored] = events.map(stored)

  /** An event of a scenario, stored as the scenario holds it, at its version. */
  private def stored(event: Given): Store.Stored =
    Store.Stored(event.eventType, event.version, event.data, event.metadata, event.id, event.recorded)

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command.WithSchemas[N, I, Rep, S, E, Rej, Sup, M],
      scenario: Scenario.Command
  ): F[Result] =
    val decoded = for
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when.supplied)
    yield (input, metadata, supplied)
    decoded.fold(
      reason => F.pure(Result.Invalid(reason)),
      (input, metadata, supplied) =>
        acquire
          .use: store =>
            store
              .seed(history(scenario.history))
              .flatMap(_.traverse(_ => store.settleReadModels *> store.run(command)(input, supplied, metadata)))
          .flatMap:
            case Left(reason)                                        => F.pure(Result.Invalid(reason))
            case Right(Left(rejection: Rejected[String] @unchecked)) =>
              F.pure(compare(scenario.expected, Right(Encode.rejection(rejection))))
            case Right(Right(accepted)) =>
              val events = accepted.events.traverse(Encode.envelope(model.events, command.metadata, _))
              F.pure(compare(scenario.expected, events.map(Outcome.Accepted(_, Encode(command.reply, accepted.reply)))))
    )

  private def compare(expected: Outcome, actual: Either[String, Outcome]): Result =
    actual.fold(Result.Invalid(_), Result.compare(expected, _))
