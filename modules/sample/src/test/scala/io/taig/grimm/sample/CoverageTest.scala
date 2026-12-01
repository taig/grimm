package io.taig.grimm.sample

import zio.test.*

/** Every element of the conference that a scenario can be tied to, but event types, has one: the scenarios are where
  * its behaviour is written down.
  */
object CoverageTest extends ZIOSpecDefault:
  val declared: List[String] =
    conferenceModel.commands.map(command => s"command:${command.name}") ++
      conferenceModel.automations.map(automation => s"automation:${automation.name}") ++
      conferenceModel.readModels.map(readModel => s"readModel:${readModel.name}")

  override def spec: Spec[TestEnvironment, Any] = suite("CoverageTest")(
    test("every command, automation and read model of the conference has at least one scenario"):
      val covered = SampleScenarios.all.map(_.element).toSet
      assertTrue(declared.filterNot(covered) == Nil)
  )
