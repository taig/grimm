package io.taig.grimm.scenario.ziotest

import cats.effect.Resource
import io.taig.grimm.EventModel
import io.taig.grimm.scenario.Outcome
import io.taig.grimm.scenario.Pure
import io.taig.grimm.scenario.Result
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.StoreRunner
import io.taig.grimm.store.Store
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

/** Scenarios as `zio-test` specs: one suite per element of the event model, one test per scenario, named by its title.
  * A failing scenario prints the expected and the actual outcome as JSON.
  */
object Scenarios:
  /** Runs every scenario on the Pure runner over `model`. */
  def pure[M](model: EventModel[?, ?, ?, ?, ?, ?, ?, M])(
      scenarios: (Scenario.Command | Scenario.Decode | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp)*
  ): Spec[Any, Nothing] =
    val runner = Pure(model)
    specs("Pure", scenarios)(scenario => ZIO.succeed(runner.run(scenario)))

  /** Runs every scenario but one that only decodes on the Store runner over `model`, each on a fresh store that
    * `acquire` yields: `Scenarios.store(conference, Store.memory[Task](conference))(…)`.
    */
  def store[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?]](model: X, acquire: Resource[Task, Store[Task, X]])(
      scenarios: (Scenario.Command | Scenario.Read | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp)*
  ): Spec[Any, Throwable] =
    val runner = StoreRunner(model, acquire)
    specs("Store", scenarios)(runner.run)

  private def specs[S <: Scenario, E](name: String, scenarios: Seq[S])(run: S => ZIO[Any, E, Result]): Spec[Any, E] =
    suite(name)(
      scenarios
        .groupBy(_.element)
        .toList
        .sortBy(_._1)
        .map((element, scenarios) =>
          suite(element)(scenarios.map(scenario => test(scenario.title)(run(scenario).map(assertion)))*)
        )*
    )

  def assertion(result: Result): TestResult = result match
    case Result.Passed                   => assertCompletes
    case Result.Failed(expected, actual) => assertNever(report(expected, actual))
    case Result.Invalid(reason)          => assertNever(s"The scenario is invalid: $reason")
    case Result.InvalidModel(violations) =>
      assertNever(violations.map(_.message).toList.mkString("The event model is invalid:\n", "\n", ""))
    case Result.Unreactable(name, exception) => assertNever(s"$name threw $exception as it took its step")

  /** Both outcomes as pretty-printed JSON, the expected one first. */
  def report(expected: Outcome, actual: Outcome): String =
    s"expected:\n${expected.toJson.spaces2}\nactual:\n${actual.toJson.spaces2}"
