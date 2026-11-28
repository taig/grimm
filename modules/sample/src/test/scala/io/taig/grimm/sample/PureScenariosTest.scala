package io.taig.grimm.sample

import io.taig.grimm.scenario.ziotest.Scenarios
import zio.test.*

/** The sample's scenarios, decided by the pure interpreter. */
object PureScenariosTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] = Scenarios.pure(conference)(RegistrationScenarios.all*)
