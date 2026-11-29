package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.MonadCancelThrow
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.EventModel
import io.taig.grimm.ReadModel
import io.taig.grimm.Rejected
import io.taig.grimm.store.Conflict
import io.taig.grimm.store.Store

import scala.NamedTuple.AnyNamedTuple

/** The Store runner: runs a scenario through a whole store, each on a fresh one that `acquire` yields, so the codecs,
  * the backend's reads and appends and everything a store does on the way are part of what it checks.
  *
  * Like the Pure runner, it fails every run of an event model that [[EventModel#validate]] finds violations in, and it
  * observes the outcome as data, never asserting. Only a failure of the store itself is raised in `F`.
  */
final class StoreRunner[F[_], X <: EventModel[?, ?, ?, ?, ?, ?]](model: X, acquire: Resource[F, Store[F, X]])(using
    F: MonadCancelThrow[F]
):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  /** Runs `scenario` on a fresh store and compares its outcome with the expected one. Decode scenarios need no store,
    * so the Pure runner runs them instead.
    */
  def run(scenario: Scenario.Command | Scenario.Read): F[Result] = violations match
    case Some(violations) => F.pure(Result.InvalidModel(violations))
    case None             =>
      scenario match
        case scenario: Scenario.Command =>
          Resolve.command(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), command(_, scenario))
        case scenario: Scenario.Read =>
          Resolve.read(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), read(_, scenario))

  /** Seeds the history, then fetches the row the scenario names, or runs its lookup, which an inline read model answers
    * by then.
    */
  private def read[S](readModel: ReadModel[?, S, ?, ?, ?, ?], scenario: Scenario.Read): F[Result] =
    def observe(answer: Store[F, X] => F[Outcome.Read]): F[Result] =
      acquire
        .use(store => store.seed(history(scenario.history)).flatMap(_.traverse(_ => answer(store))))
        .map:
          case Left(reason)                 => Result.Invalid(reason)
          case Right(actual: Outcome.Found) =>
            scenario.expected match
              case expected: Outcome.Found => compare(expected.unordered, Right(actual.unordered))
              case expected                => compare(expected, Right(actual))
          case Right(actual) => compare(scenario.expected, Right(actual))

    scenario.expected match
      case Outcome.Fetched(key, _) =>
        observe(store =>
          store.fetch(readModel, key).map(state => Outcome.Fetched(key, Encode(readModel.schema, state)))
        )
      case Outcome.Found(name, arguments, _) =>
        Resolve
          .lookup(readModel, name, arguments)
          .fold(
            reason => F.pure(Result.Invalid(reason)),
            lookup =>
              observe: store =>
                store
                  .rows(lookup, arguments)
                  .map(rows => Outcome.Found(name, arguments, rows.map(row => Encode(readModel.schema, row.state))))
          )

  /** The events of a scenario's history, stored as the scenario holds them, at their versions, so that the store reads
    * and upcasts them.
    */
  private def history(events: List[Given]): List[Store.Stored] = events.map: event =>
    Store.Stored(event.eventType, event.version, event.data, event.metadata, event.id, event.recorded)

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[N, I, Rep, S, E, Rej, Sup, M],
      scenario: Scenario.Command
  ): F[Result] =
    val decoded = for
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when)
    yield (input, metadata, supplied)
    decoded.fold(
      reason => F.pure(Result.Invalid(reason)),
      (input, metadata, supplied) =>
        acquire
          .use: store =>
            store
              .seed(history(scenario.history))
              .flatMap(_.traverse(_ => store.run(command)(input, supplied, metadata)))
          .flatMap:
            case Left(reason)                    => F.pure(Result.Invalid(reason))
            case Right(Left(Conflict(attempts))) =>
              // The runner is the store's only writer, so nothing can have raced it
              F.raiseError(IllegalStateException(s"A scenario conflicted after $attempts attempts"))
            case Right(Left(rejection: Rejected[String] @unchecked)) =>
              F.pure(compare(scenario.expected, Right(Encode.rejection(rejection))))
            case Right(Right(accepted)) =>
              val events = accepted.events.traverse(Encode.envelope(model.events, command.metadata, _))
              F.pure(compare(scenario.expected, events.map(Outcome.Accepted(_, Encode(command.reply, accepted.reply)))))
    )

  private def compare(expected: Outcome, actual: Either[String, Outcome]): Result =
    actual.fold(
      Result.Invalid(_),
      actual => if actual == expected then Result.Passed else Result.Failed(expected, actual)
    )
