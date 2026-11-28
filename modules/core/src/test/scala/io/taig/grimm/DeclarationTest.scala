package io.taig.grimm

import zio.test.*

import scala.compiletime.testing.Error
import scala.compiletime.testing.typeCheckErrors

/** What a declaration refuses at compile time. Every case checks the mistake against a correct twin, so a test can't
  * pass merely because its snippet is broken in some other way.
  */
object DeclarationTest extends ZIOSpecDefault:
  def messages(errors: List[Error]): String = errors.map(_.message).mkString("\n")

  override def spec: Spec[TestEnvironment, Any] = suite("DeclarationTest")(
    test("decide may only return a listed rejection"):
      val listed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Borrow", input = shelfId).emits(borrowed).rejects(ShelfFull).decide((_, _, _, _) => Left(ShelfFull))
      """)
      val unlisted = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Borrow", input = shelfId).emits(borrowed).rejects(ShelfFull).decide((_, _, _, _) => Left(Banned))
      """)
      assertTrue(listed.isEmpty, unlisted.nonEmpty)
    ,
    test("decide may only emit a declared event type"):
      val declared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Join", input = memberId)
          .emits(joined)
          .decide((member, _, _, _) => Right(Accept(List(joined(Joined(member))), ())))
      """)
      val undeclared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Join", input = memberId)
          .emits(joined)
          .decide((_, _, _, _) => Right(Accept(List(shelfBuilt(ShelfBuilt(ShelfId("a"), 1))), ())))
      """)
      assertTrue(declared.isEmpty, undeclared.nonEmpty)
    ,
    test("a tag is selected by a field path"):
      val path = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(e => Shelf.of(e.shelf))
      """)
      val computed = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(e => Shelf.of(ShelfId("a")))
      """)
      val method = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(e => Shelf.of(e.shelf.copy()))
      """)
      assertTrue(path.isEmpty, computed.nonEmpty, method.nonEmpty)
    ,
    test("a tag's field has the tag type's value type"):
      val matching = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        borrowed.tags(e => Member.of(e.member))
      """)
      val mismatching = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        borrowed.tags(e => Member.of(e.location.shelf))
      """)
      assertTrue(matching.isEmpty, mismatching.nonEmpty)
    ,
    test("a projection only consumes event types that declare the tag type it is kept by, naming both"):
      val carried = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        projection("Members", by = Member)(0).on(joined)((count, _) => count + 1)
      """)
      val missing = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        projection("Shelves", by = Shelf)(0).on(joined)((count, _) => count + 1)
      """)
      assertTrue(
        carried.isEmpty,
        messages(missing).contains(
          "The event type (\"Joined\" : String) doesn't declare the tag type (\"Shelf\" : String)"
        )
      )
    ,
    test("a decision model reads a projection only for a parameter of the tag type it is kept by"):
      val same = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Lender = tagType("Lender", memberId)
        decisionModel("Lending", (member = Member, lender = Lender)).reads(p => (loans = Loans.of(p.member)))
      """)
      // Same value type, different tag type: the read would query `Member:<lender>`
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Lender = tagType("Lender", memberId)
        decisionModel("Lending", (member = Member, lender = Lender)).reads(p => (loans = Loans.of(p.lender)))
      """)
      // Reaching through the parameter to its value would read it for any tag type that shares the value type
      val through = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Lender = tagType("Lender", memberId)
        decisionModel("Lending", (member = Member, lender = Lender)).reads(p => (loans = Loans.of(p.lender.value)))
      """)
      assertTrue(same.isEmpty, other.nonEmpty, through.nonEmpty)
    ,
    test("an inline model reads a projection for a field of the input with the value type of its tag type"):
      val matching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Peek", input = borrowInput).reads(i => (loans = Loans.of(i.member)))
      """)
      val mismatching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command("Peek", input = borrowInput).reads(i => (loans = Loans.of(i.shelf)))
      """)
      assertTrue(matching.isEmpty, mismatching.nonEmpty)
    ,
    test("no two event types in a set share a name, also when sets are combined"):
      val distinct = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(shelfBuilt, borrowed) ++ Events(joined)
      """)
      val duplicate = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(shelfBuilt, borrowed, event("Borrowed")(location))
      """)
      val combined = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(shelfBuilt, borrowed) ++ Events(event("Borrowed")(location))
      """)
      assertTrue(
        distinct.isEmpty,
        messages(duplicate) == "Two event types are named Borrowed",
        messages(combined) == "Two event types are named Borrowed"
      )
    ,
    test("no two commands of an event model share a name"):
      val distinct = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(events, commands = (borrow, move))
      """)
      val duplicate = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(events, commands = (borrow, command("Borrow", input = borrowInput).decide((_, _, _, _) => Right(Accept(Nil, ())))))
      """)
      assertTrue(distinct.isEmpty, messages(duplicate) == "Two commands are named Borrow")
    ,
    test("the commands of an event model only emit event types of its event set"):
      val contained = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(Events(shelfBuilt, borrowed, joined, bookMoved), commands = (borrow, move))
      """)
      val missing = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(Events(shelfBuilt, borrowed, joined), commands = (borrow, move))
      """)
      assertTrue(
        contained.isEmpty,
        messages(missing).startsWith(
          "The command (\"Move\" : String) emits an event type the event set doesn't contain"
        )
      )
  )
