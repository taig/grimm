package io.taig.grimm.scenario.ziotest

import io.taig.grimm.EventModel
import io.taig.grimm.scenario.Outcome
import io.taig.grimm.scenario.Pure
import io.taig.grimm.scenario.Result
import io.taig.grimm.scenario.Scenario
import zio.test.*

/** Scenarios as `zio-test` specs: one suite per element of the event model, one test per scenario, named by its title.
  * A failing scenario prints the expected and the actual outcome as JSON.
  */
object Scenarios:
  /** Runs every scenario on the Pure runner over `model`. */
  def pure[M](model: EventModel[?, ?, ?, M])(scenarios: Scenario*): Spec[Any, Nothing] =
    val runner = Pure(model)
    suite("Pure")(
      scenarios
        .groupBy(_.element)
        .toList
        .sortBy(_._1)
        .map((element, scenarios) => suite(element)(scenarios.map(s => test(s.title)(assertion(runner.run(s))))*))*
    )

  def assertion(result: Result): TestResult = result match
    case Result.Passed                   => assertCompletes
    case Result.Failed(expected, actual) => assertNever(report(expected, actual))
    case Result.Invalid(reason)          => assertNever(s"The scenario is invalid: $reason")
    case Result.InvalidModel(violations) =>
      assertNever(violations.map(_.message).toList.mkString("The event model is invalid:\n", "\n", ""))

  /** Both outcomes as pretty-printed JSON, the expected one first. */
  def report(expected: Outcome, actual: Outcome): String =
    s"expected:\n${expected.toJson.spaces2}\nactual:\n${actual.toJson.spaces2}"
