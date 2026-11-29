package io.taig.grimm.store.postgres

import cats.effect.Resource
import io.taig.grimm.scenario.Conformance
import zio.*
import zio.interop.catz.*
import zio.test.*

object PostgresConformanceTest extends ZIOSpecDefault:
  // Batches of two, so the conformance suite's reads span several of them
  override def spec: Spec[TestEnvironment, Any] =
    Conformance(readModels =>
      Resource.eval(TestPostgres.fresh).flatMap(config => PostgresBackend[Task](config.copy(batchSize = 2), readModels))
    )
      @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock
