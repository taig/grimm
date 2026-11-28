package io.taig.grimm.sample

import io.taig.grimm.scenario.ziotest.Scenarios
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.Task
import zio.interop.catz.*
import zio.test.*

/** The sample's scenarios, run through a fresh in-memory store each. */
object StoreScenariosTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] =
    Scenarios.store(conferenceModel, Store.memory[Task](conferenceModel))(SampleScenarios.commands*)
