package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import zio.test.*

/** Every element of the conference that a scenario can be tied to, but event types, has one: the scenarios are where
  * its behaviour is written down.
  */
object CoverageTest extends ZIOSpecDefault:
  val declared: List[String] =
    conferenceModel.commands.map(command => s"command:${command.name}") ++
      conferenceModel.automations.map(automation => s"automation:${automation.name}") ++
      conferenceModel.jobs.map(job => s"job:${job.name}") ++
      conferenceModel.readModels.map(readModel => s"readModel:${readModel.name}")

  /** What the conference declares that none of `scenarios` is tied to. */
  def uncovered(scenarios: List[Scenario]): List[String] = declared.filterNot(scenarios.map(_.element).toSet)

  override val spec: Spec[TestEnvironment, Any] = suite("CoverageTest")(
    test("every command, automation, job and read model of the conference has at least one scenario"):
      assertTrue(uncovered(SampleScenarios.all) == Nil)
    ,
    test("one of each kind is named if its scenarios are missing"):
      val elements = List(
        "command:RecordTranscript",
        "automation:TranslateAbstract",
        "job:TranscribeRecording",
        "readModel:Recordings"
      )
      assertTrue(uncovered(SampleScenarios.all.filterNot(scenario => elements.contains(scenario.element))) == elements)
  )
