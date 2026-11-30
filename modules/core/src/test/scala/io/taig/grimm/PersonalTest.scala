package io.taig.grimm

import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import zio.test.*

object PersonalTest extends ZIOSpecDefault:
  val ada: MemberId = MemberId("ada")

  override def spec: Spec[TestEnvironment, Any] = suite("PersonalTest")(
    test("map reshapes a revealed value and leaves a shredded one shredded, naming the same subject"):
      val revealed: Personal[MemberId, String] = Revealed(ada, "Ada Lovelace")
      val shredded: Personal[MemberId, String] = Shredded(ada)
      assertTrue(
        revealed.map(_.length) == Revealed(ada, 12),
        shredded.map(_.length) == Shredded(ada)
      )
    ,
    test("toString never shows a revealed value, only its subject"):
      val revealed: Personal[MemberId, String] = Revealed(ada, "Ada Lovelace")
      assertTrue(
        revealed.toString == "Revealed(MemberId(ada), ***)",
        Shredded(ada).toString == "Shredded(MemberId(ada))",
        !Some(revealed).toString.contains("Lovelace")
      )
  )
