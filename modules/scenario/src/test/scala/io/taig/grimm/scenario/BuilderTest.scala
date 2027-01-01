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
    ,
    test("a job's scenario states a call only if the job makes one, and giving up never does, nor skips"):
      val stated = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.grimm.Wishing.*
        import io.taig.grimm.scenario.WishingScenarios.*
        scenario(orderBooks, "Skipped").whenAttempted(wish, noon, (id = id)).answering(BookId("1"), 0).thenSkipped(BookId("1"))
        scenario(remindMembers, "Skipped").whenAttempted(alice, noon, (now = noon)).thenSkipped
        scenario(orderBooks, "Idle").whenGivenUp(wish, noon, denial).thenIdle
      """)
      val answered = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.grimm.Wishing.*
        import io.taig.grimm.scenario.WishingScenarios.*
        scenario(remindMembers, "Answered").whenAttempted(alice, noon, (now = noon)).answering(BookId("1"), 0)
      """)
      val unasked = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.grimm.Wishing.*
        import io.taig.grimm.scenario.WishingScenarios.*
        scenario(orderBooks, "Issued").whenAttempted(wish, noon, (id = id)).thenIssued(Nil, librarian)
      """)
      val called = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.grimm.Wishing.*
        import io.taig.grimm.scenario.WishingScenarios.*
        scenario(orderBooks, "Called").whenAttempted(wish, noon, (id = id)).thenCalled(BookId("1"))
      """)
      val skipped = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.grimm.Wishing.*
        import io.taig.grimm.scenario.WishingScenarios.*
        scenario(orderBooks, "Skipped").whenGivenUp(wish, noon, denial).thenSkipped
      """)
      assertTrue(
        stated.map(_.message) == Nil,
        answered.exists(_.message.endsWith("Required: Nothing")),
        unasked.exists(_.message.startsWith("Cannot prove that EmptyTuple =:= io.taig.grimm.Port[")),
        called.exists(_.message.startsWith("value thenCalled is not a member of ")),
        skipped.exists(_.message.startsWith("value thenSkipped is not a member of "))
      )
  )
