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
      assertTrue(same.isEmpty, other.nonEmpty)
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
  )
