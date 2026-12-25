package io.taig.grimm

import io.taig.grimm.Fixture.Member
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.otter.Field
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent
import zio.test.*

object PersonalTest extends ZIOSpecDefault:
  val ada: MemberId = MemberId("ada")

  /** A member with their children, who are members too. */
  final case class Family(name: Personal[MemberId, String], children: List[Family])

  val Household = subject("Household", JsonComponent.string)

  override val spec: Spec[TestEnvironment, Any] = suite("PersonalTest")(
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
    ,
    test("a survey finds a schema's personal values with their subjects, wherever in it they are"):
      import JsonComponent.*
      val name = personal(Member, string)
      val document = field("name", name).toRecord
      val holding: List[Json.Node[?, ?]] = List(
        name,
        name.nullable,
        document,
        field("name", name).optional(Field.Presence.Omitted).toRecord,
        collection.list(name),
        dictionary.list(name),
        name :* string,
        branch("text", string) :+ branch("name", document),
        field("documents", collection.list(document.nullable)).toRecord
      )
      val plain: List[Json.Node[?, ?]] = List(string, int.nullable, dictionary.list(string), Fixture.donation)
      val nested = personal(Member, field("household", personal(Household, string)).toRecord)
      assertTrue(
        holding.map(Personal.Survey(_)) ==
          holding.map(_ => Personal.Survey(List(Member), nested = Nil, reserved = false)),
        plain.map(Personal.Survey(_)).distinct == List(Personal.Survey.empty),
        Personal.Survey(nested) == Personal.Survey(List(Member, Household), List(Household), reserved = false),
        Personal.Survey(collection.list(field("$personal", string).toRecord)) ==
          Personal.Survey(Nil, nested = Nil, reserved = true)
      )
    ,
    test("a survey of a recursive schema ends"):
      import JsonComponent.*
      lazy val family: Json.Record[Family] =
        (field("name", personal(Member, string)) :* field("children", collection.list(family))).to[Family]
      assertTrue(Personal.Survey(family) == Personal.Survey(List(Member), nested = Nil, reserved = false))
  )
