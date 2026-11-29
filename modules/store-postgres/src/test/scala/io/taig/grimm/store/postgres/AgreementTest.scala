package io.taig.grimm.store.postgres

import cats.effect.Resource
import io.taig.grimm.scenario.Agreement
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.*
import zio.interop.catz.*
import zio.test.*

/** The in-memory store and the Postgres store answer every lookup kind alike. */
object AgreementTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] =
    Agreement(
      Store.memory[Task](Agreement.model),
      Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](Agreement.model, _))
    ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
