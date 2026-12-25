package io.taig.grimm.scenario

import zio.test.*

import scala.compiletime.testing.typeCheckErrors

/** What the typed builders refuse at compile time, each mistake checked against a correct twin.
  *
  * The snippets are strings, so the incremental compiler doesn't know they depend on the builders: after changing one,
  * change this file too, or its tests run against the classes it was last compiled with.
  */
object BuilderTest extends ZIOSpecDefault:
  override val spec: Spec[TestEnvironment, Any] = suite("BuilderTest")(
    test("only a command that is given its schemas has scenarios"):
      val written = typeCheckErrors("""
        import io.taig.grimm.{Accept, command}
        import io.taig.grimm.Fixture.{*, given}
        val visit = command[MemberId]("Visit")
          .decide((_, _, _, _) => Right(Accept(Nil, 3)))
          .schemas(input = memberId, reply = io.taig.otter.component.JsonComponent.int)
        scenario(visit, "A member visits").when(MemberId("ada"), Author(None)).thenAccepted(Nil, 3)
      """)
      val unwritten = typeCheckErrors("""
        import io.taig.grimm.{Accept, command}
        import io.taig.grimm.Fixture.{*, given}
        val visit = command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, 3)))
        scenario(visit, "A member visits").when(MemberId("ada"), Author(None)).thenAccepted(Nil, 3)
      """)
      assertTrue(
        written.map(_.message) == Nil,
        unwritten.map(_.message) == List(
          "The command Visit has no scenarios until it is given the schemas of its input and its reply, which end its " +
            "declaration: .schemas(input = …, reply = …)"
        )
      )
  )
