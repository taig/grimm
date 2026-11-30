package io.taig.grimm.scenario

import io.circe.Json
import io.taig.grimm.Fixture.*
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.personal
import io.taig.otter.JsonCirce
import io.taig.otter.component.JsonComponent.string
import zio.test.*

/** The plaintext form of a personal value: what a scenario holds and what the store encrypts. */
object PersonalJsonTest extends ZIOSpecDefault:
  val name: io.taig.otter.Json[Personal[MemberId, String]] = personal(Member, string)

  def envelope(fields: (String, Json)*): Json = Json.obj("$personal" -> Json.obj(fields*))

  override def spec: Spec[TestEnvironment, Any] = suite("PersonalJsonTest")(
    test("a revealed value is written under $personal with its subject's tag, and read back"):
      val written = JsonCirce.encoder(name)(Revealed(MemberId("ada"), "Ada"))
      assertTrue(
        written == envelope("subject" -> Json.fromString("Member:ada"), "value" -> Json.fromString("Ada")),
        JsonCirce.decoder(name).decodeJson(written) == Right(Revealed(MemberId("ada"), "Ada"))
      )
    ,
    test("a shredded value is written without a value, and read back without a key"):
      val written = JsonCirce.encoder(name)(Shredded(MemberId("ada")))
      assertTrue(
        written == envelope("subject" -> Json.fromString("Member:ada")),
        JsonCirce.decoder(name).decodeJson(written) == Right(Shredded(MemberId("ada")))
      )
    ,
    test("a value of another subject's tag type doesn't read"):
      val foreign = envelope("subject" -> Json.fromString("Shelf:front"), "value" -> Json.fromString("Ada"))
      assertTrue(JsonCirce.decoder(name).decodeJson(foreign).isLeft)
  )
