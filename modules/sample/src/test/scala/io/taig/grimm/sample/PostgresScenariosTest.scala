package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.scenario.ziotest.Scenarios
import io.taig.grimm.store.Store
import io.taig.grimm.store.postgres.*
import zio.Task
import zio.interop.catz.*
import zio.test.*

/** The sample's scenarios, run through a fresh Postgres store each. Tagged `postgres`, so a run without Docker can
  * leave it out with `-ignore-tags postgres`.
  */
object PostgresScenariosTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] =
    Scenarios.store(
      conferenceModel,
      Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))
    )(
      SampleScenarios.commands*
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
