package io.taig.grimm.sample

import io.circe.parser.parse
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.ziotest.Scenarios
import io.taig.otter.JsonCirce
import zio.test.*

/** The sample's scenarios written as JSON text, read back against the conference, and decided by the pure interpreter.
  */
object JsonScenariosTest extends ZIOSpecDefault:
  val decoded: List[Either[io.circe.Error, Scenario]] = SampleScenarios.all.map: scenario =>
    parse(JsonCirce.encoder(Scenario.schema)(scenario).spaces2).flatMap(Scenario.decoder(conferenceModel).decodeJson)

  override val spec: Spec[TestEnvironment, Any] = suite("JsonScenariosTest")(
    test("the sample's scenarios survive a JSON round trip"):
      assertTrue(decoded == SampleScenarios.all.map(Right(_)))
    ,
    Scenarios.pure(conferenceModel)(decoded.collect {
      case Right(
            scenario: (Scenario.Command | Scenario.Decode | Scenario.Reaction | Scenario.Attempt | Scenario.GivingUp)
          ) =>
        scenario
    }*)
  )
