package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.MonadCancelThrow
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.EventModel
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
final class StoreRunner[F[_], X <: EventModel[?, ?, ?, ?, ?]](model: X, acquire: Resource[F, Store[F, X]])(using
    F: MonadCancelThrow[F]
):
  private val violations: Option[NonEmptyList[EventModel.Violation]] = NonEmptyList.fromList(model.validate)

  /** Runs `scenario` on a fresh store and compares its outcome with the expected one. Decode scenarios need no store,
    * so the Pure runner runs them instead.
    */
  def run(scenario: Scenario.Command): F[Result] = violations match
    case Some(violations) => F.pure(Result.InvalidModel(violations))
    case None             =>
      Resolve.command(model, scenario).fold(reason => F.pure(Result.Invalid(reason)), command(_, scenario))

  private def command[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[N, I, Rep, S, E, Rej, Sup, M],
      scenario: Scenario.Command
  ): F[Result] =
    val decoded = for
      input <- Decode(command.input, scenario.when.input, "input")
      metadata <- Decode(command.metadata.schema, scenario.when.metadata, "metadata")
      supplied <- Decode.supplied(command, scenario.when)
    yield (input, metadata, supplied)
    // Stored as the scenario holds them, at their versions, so that the store reads and upcasts them
    val history = scenario.history.map: event =>
      Store.Stored(event.eventType, event.version, event.data, event.metadata, event.id, event.recorded)

    decoded.fold(
      reason => F.pure(Result.Invalid(reason)),
      (input, metadata, supplied) =>
        acquire
          .use: store =>
            store.seed(history).flatMap(_.traverse(_ => store.run(command)(input, supplied, metadata)))
          .flatMap:
            case Left(reason)                    => F.pure(Result.Invalid(reason))
            case Right(Left(Conflict(attempts))) =>
              // The runner is the store's only writer, so nothing can have raced it
              F.raiseError(IllegalStateException(s"A scenario conflicted after $attempts attempts"))
            case Right(Left(rejection: Rejected[String] @unchecked)) =>
              F.pure(compare(scenario, Right(Encode.rejection(rejection))))
            case Right(Right(accepted)) =>
              val events = accepted.events.traverse(Encode.envelope(model.events, command.metadata, _))
              F.pure(compare(scenario, events.map(Outcome.Accepted(_, Encode(command.reply, accepted.reply)))))
    )

  private def compare(scenario: Scenario.Command, actual: Either[String, Outcome]): Result =
    actual.fold(
      Result.Invalid(_),
      actual => if actual == scenario.expected then Result.Passed else Result.Failed(scenario.expected, actual)
    )
