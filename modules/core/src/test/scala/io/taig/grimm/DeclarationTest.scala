package io.taig.grimm

import zio.test.*

import scala.compiletime.testing.Error
import scala.compiletime.testing.typeCheckErrors

/** What a declaration refuses at compile time. Every case checks the mistake against a correct twin, so a test can't
  * pass merely because its snippet is broken in some other way.
  *
  * The snippets are strings, so the incremental compiler doesn't know they depend on the declarations: after changing
  * one, change this file too, or its tests run against the classes it was last compiled with.
  */
object DeclarationTest extends ZIOSpecDefault:
  def messages(errors: List[Error]): String = errors.map(_.message).mkString("\n")

  override val spec: Spec[TestEnvironment, Any] = suite("DeclarationTest")(
    test("a command is declared with the type of its input alone, and the type of its reply follows from decide"):
      val declared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        final case class Visitor(member: MemberId, greet: String => String)
        val visit = command[Visitor]("Visit")
          .reads(input => (loans = Loans.of(input.member)))
          .rejects(TooManyLoans)
          .decide: (input, state, _, _) =>
            if state.loans > 2 then Left(TooManyLoans(state.loans)) else Right(Accept(Nil, input.greet))
        val replying: Either[Rejected[String], Accept[String, String => String]] =
          visit.decide(Visitor(MemberId("ada"), identity), (loans = 0), NamedTuple.Empty, Author(None))
      """)
      val otherReply = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val visit = command[MemberId]("Visit").decide((member, _, _, _) => Right(Accept(Nil, member)))
        val replying: Either[Rejected[String], Accept[String, ShelfId]] =
          visit.decide(MemberId("ada"), NamedTuple.Empty, NamedTuple.Empty, Author(None))
      """)
      assertTrue(messages(declared) == "", messages(otherReply).contains("ShelfId"))
    ,
    test("a command is given the schemas of exactly its input and its reply, and none for a reply that is Unit"):
      val both = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, 3))).schemas(input = memberId, reply = int)
      """)
      val wider = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit")
          .decide((member, _, _, _) => Right(Accept(Nil, Some(member))))
          .schemas(input = memberId, reply = memberId.nullable)
      """)
      val unit = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, ()))).schemas(input = memberId)
      """)
      val otherInput = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, 3))).schemas(input = shelfId, reply = int)
      """)
      val otherReply = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, 3))).schemas(input = memberId, reply = uuid)
      """)
      val missingReply = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        command[MemberId]("Visit").decide((_, _, _, _) => Right(Accept(Nil, 3))).schemas(input = memberId)
      """)
      assertTrue(
        messages(both) == "",
        messages(wider) == "",
        messages(unit) == "",
        messages(otherInput).contains("ShelfId"),
        messages(otherReply).contains("UUID"),
        messages(missingReply).contains("reply")
      )
    ,
    test("decide may only return a listed rejection"):
      val listed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[ShelfId]("Borrow").emits(borrowed).rejects(ShelfFull).decide((_, _, _, _) => Left(ShelfFull))
      """)
      val unlisted = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[ShelfId]("Borrow").emits(borrowed).rejects(ShelfFull).decide((_, _, _, _) => Left(Banned))
      """)
      assertTrue(listed.isEmpty, unlisted.nonEmpty)
    ,
    test("decide may return every rejection of a group it lists, in groups as deep as wanted, and no other"):
      val grouped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        def present(member: MemberId): Either[MemberPresence.Refusals, MemberId] =
          if member.value.isEmpty then Left(MemberPresence.Unknown) else Left(MemberPresence.Suspended(member))
        command[Borrow]("Visit")
          .rejects(visiting, TooManyLoans)
          .decide: (input, _, _, _) =>
            for
              _ <- present(input.member)
              _ <- Either.cond(input.shelf.value.nonEmpty, (), ShelfPresence.Unknown)
              _ <- Either.cond(input.shelf.value != "full", (), ShelfFull)
              _ <- Either.cond(input.member.value != "mallory", (), Banned)
              _ <- Left(TooManyLoans(3))
            yield Accept(Nil, ())
      """)
      val alone = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        command[Borrow]("Visit")
          .rejects(ShelfPresence.refusals)
          .decide((_, _, _, _) => Left(ShelfFull))
      """)
      val unlisted = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        command[Borrow]("Visit")
          .rejects(MemberPresence.refusals, ShelfPresence.refusals)
          .decide((_, _, _, _) => Left(Banned))
      """)
      val unlistedData = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        command[Borrow]("Visit")
          .rejects(MemberPresence.refusals, ShelfPresence.refusals)
          .decide((_, _, _, _) => Left(TooManyLoans(3)))
      """)
      val unlistedGroup = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        def present(member: MemberId): Either[MemberPresence.Refusals, MemberId] = Right(member)
        command[Borrow]("Visit")
          .rejects(ShelfPresence.refusals, MemberPresence.Unknown)
          .decide((input, _, _, _) => present(input.member).map(_ => Accept(Nil, ())))
      """)
      val foreign = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Checks.*
        command[Borrow]("Visit").rejects(MemberPresence.refusals, (ShelfPresence.refusals, joined))
      """)
      assertTrue(
        messages(grouped) == "",
        messages(alone) == "",
        messages(unlisted).contains("Banned"),
        messages(unlistedData).contains("TooManyLoans"),
        messages(unlistedGroup).contains("MemberPresence.Refusals"),
        messages(foreign).contains("is neither a rejection nor a group of rejections")
      )
    ,
    test("decide may only emit a declared event type"):
      val declared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[MemberId]("Join")
          .emits(joined)
          .decide((member, _, _, _) => Right(Accept(List(joined(Joined(member))), ())))
      """)
      val undeclared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[MemberId]("Join")
          .emits(joined)
          .decide((_, _, _, _) => Right(Accept(List(shelfBuilt(ShelfBuilt(ShelfId("a"), 1))), ())))
      """)
      assertTrue(declared.isEmpty, undeclared.nonEmpty)
    ,
    test("a tag is selected by a field path"):
      val path = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(event => Shelf.of(event.shelf))
      """)
      val computed = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(event => Shelf.of(ShelfId("a")))
      """)
      val method = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Moved")(location).tags(event => Shelf.of(event.shelf.copy()))
      """)
      assertTrue(path.isEmpty, computed.nonEmpty, method.nonEmpty)
    ,
    test("a tag's field has the tag type's value type"):
      val matching = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        borrowed.tags(event => Member.of(event.member))
      """)
      val mismatching = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        borrowed.tags(event => Member.of(event.location.shelf))
      """)
      assertTrue(matching.isEmpty, mismatching.nonEmpty)
    ,
    test("a bare tag type tags every event of a type, or those whose field is true, and selects no value"):
      val always = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Shelved")(location).tags(event => (Shelf.of(event.shelf), Rare.always))
      """)
      val when = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Rare.when(event.rare))
      """)
      val notBoolean = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Rare.when(event.shelf))
      """)
      val valued = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Rare.of(event.shelf))
      """)
      val bare = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Shelf.always)
      """)
      assertTrue(always.isEmpty, when.isEmpty, notBoolean.nonEmpty, valued.nonEmpty, bare.nonEmpty)
    ,
    test("a valued tag type selects one value, at most one, or each of a collection, as the field's type allows"):
      val one = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Shelf.of(event.shelf))
      """)
      val optional = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Back")(returning).tags(event => Member.optional(event.member))
      """)
      val each = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Member.each(event.donors))
      """)
      val oneOfOptional = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Back")(returning).tags(event => Member.of(event.member))
      """)
      val optionalOfOne = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Back")(returning).tags(event => Shelf.optional(event.shelf))
      """)
      val eachOfOne = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Shelf.each(event.shelf))
      """)
      val oneOfEach = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Given")(donation).tags(event => Member.of(event.donors))
      """)
      assertTrue(
        one.isEmpty,
        optional.isEmpty,
        each.isEmpty,
        oneOfOptional.nonEmpty,
        optionalOfOne.nonEmpty,
        eachOfOne.nonEmpty,
        oneOfEach.nonEmpty
      )
    ,
    test("a tag selector can't reach into a personal value, which a tag would hold in clear"):
      val beside = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Introduced")(introduction).tags(event => Member.of(event.member))
      """)
      val into = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Introduced")(introduction).tags(event => Member.of(event.profile.name.subject))
      """)
      val whole = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Introduced")(introduction).tags(event => Member.of(event.profile.name))
      """)
      val through = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        event("Introduced")(introduction).tags(event => Member.optional(event.profile.phone.present.subject))
      """)
      assertTrue(beside.isEmpty, into.nonEmpty, whole.nonEmpty, through.nonEmpty)
    ,
    test("an event type erases a subject it carries as a tag, and no other tag type"):
      val carried = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.otter.component.JsonComponent.*
        event("Left")(field("member", memberId).toRecord).tags(event => Member.of(event)).erases(Member)
      """)
      val uncarried = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.otter.component.JsonComponent.*
        val Reader = subject("Reader", memberId)
        event("Left")(field("member", memberId).toRecord).tags(event => Member.of(event)).erases(Reader)
      """)
      val untagged = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.otter.component.JsonComponent.*
        event("Left")(field("member", memberId).toRecord).erases(Member)
      """)
      val tagType = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        import io.taig.otter.component.JsonComponent.*
        event("Emptied")(field("shelf", shelfId).toRecord).tags(event => Shelf.of(event)).erases(Shelf)
      """)
      assertTrue(carried.isEmpty, uncarried.nonEmpty, untagged.nonEmpty, tagType.nonEmpty)
    ,
    test("a subject is a valued tag type, and its name has no colon either"):
      val valued = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        val Reader = subject("Reader", memberId)
        event("Introduced")(introduction).tags(event => Reader.of(event.member))
      """)
      val colon = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        subject("Re:ader", memberId)
      """)
      assertTrue(valued.isEmpty, messages(colon) == "A tag type's name can't contain a colon: Re:ader")
    ,
    test("a tag type's name has no colon, which separates it from the value in a stored tag"):
      val plain = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        (tagType("ShelfRow", shelfId), tagType("Rare"))
      """)
      val valued = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        tagType("Shelf:Row", shelfId)
      """)
      val bare = typeCheckErrors("""
        import io.taig.grimm.Fixture.*
        tagType("Rare:Book")
      """)
      assertTrue(
        plain.isEmpty,
        messages(valued) == "A tag type's name can't contain a colon: Shelf:Row",
        messages(bare) == "A tag type's name can't contain a colon: Rare:Book"
      )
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
        decisionModel("Lending", (member = Member, lender = Lender))
          .reads(parameters => (loans = Loans.of(parameters.member)))
      """)
      // Same value type, different tag type: the read would query `Member:<lender>`
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Lender = tagType("Lender", memberId)
        decisionModel("Lending", (member = Member, lender = Lender))
          .reads(parameters => (loans = Loans.of(parameters.lender)))
      """)
      // Reaching through the parameter to its value would read it for any tag type that shares the value type
      val through = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Lender = tagType("Lender", memberId)
        decisionModel("Lending", (member = Member, lender = Lender))
          .reads(parameters => (loans = Loans.of(parameters.lender.value)))
      """)
      assertTrue(same.isEmpty, other.nonEmpty, through.nonEmpty)
    ,
    test("a parameter is bound with exactly its shape: a value, an optional value or a set of values"):
      val optional = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Returned]("Return").reads(Returning)(input => (shelf = input.shelf, member = input.member))
      """)
      val each = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Donated]("Donate").reads(Donating)(input => (shelf = input.shelf, donors = input.donors))
      """)
      val optionalByValue = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Borrow]("Borrow").reads(Returning)(input => (shelf = input.shelf, member = input.member))
      """)
      val eachByValue = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Borrow]("Borrow").reads(Donating)(input => (shelf = input.shelf, donors = input.member))
      """)
      val valueByOptional = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Returned]("Return").reads(Lending)(input => (member = input.member, shelf = input.shelf))
      """)
      assertTrue(
        optional.isEmpty,
        each.isEmpty,
        optionalByValue.nonEmpty,
        eachByValue.nonEmpty,
        valueByOptional.nonEmpty
      )
    ,
    test("a read of an optional parameter is an option, and of an each parameter a map keyed by the value"):
      val optional = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Returned]("Return")
          .reads(Returning)(input => (shelf = input.shelf, member = input.member))
          .decide((_, state, _, _) => Right(Accept(Nil, state.loans: Option[Int])))
      """)
      val each = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Donated]("Donate")
          .reads(Donating)(input => (shelf = input.shelf, donors = input.donors))
          .decide((_, state, _, _) => Right(Accept(Nil, state.loans: Map[MemberId, Int])))
      """)
      val optionalOfAnotherTagType = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        decisionModel("Returning", (member = Member.optional))
          .reads(parameters => (shelf = Shelves.of(parameters.member)))
      """)
      assertTrue(optional.isEmpty, each.isEmpty, optionalOfAnotherTagType.nonEmpty)
    ,
    test("a nested model binds each parameter to a parameter of the same tag type, which gives its state its shape"):
      val same = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        decisionModel("Outer", (who = Member, where = Shelf))
          .reads(parameters => (inner = Lending(member = parameters.who, shelf = parameters.where)))
      """)
      val tagType = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        decisionModel("Outer", (who = Member, where = Shelf))
          .reads(parameters => (inner = Lending(member = parameters.who, shelf = parameters.who)))
      """)
      val optional = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Outer = decisionModel("Outer", (who = Member.optional, where = Shelf))
          .reads(parameters => (inner = Lending(member = parameters.who, shelf = parameters.where)))
        command[Returned]("Return")
          .reads(Outer)(input => (who = input.member, where = input.shelf))
          .decide((_, state, _, _) => Right(Accept(Nil, state.inner.map(_.loans): Option[Int])))
      """)
      // The model's own optional parameter takes an optional one alone, as it says itself what it reads without it
      val value = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        decisionModel("Outer", (who = Member, where = Shelf))
          .reads(parameters => (inner = Returning(shelf = parameters.where, member = parameters.who)))
      """)
      val missing = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        decisionModel("Outer", (who = Member, where = Shelf))
          .reads(parameters => (inner = Lending(member = parameters.who)))
      """)
      assertTrue(same.isEmpty, tagType.nonEmpty, optional.isEmpty, value.nonEmpty, missing.nonEmpty)
    ,
    test("an inline model reads a projection for a field of the input with the value type of its tag type"):
      val matching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Borrow]("Peek").reads(input => (loans = Loans.of(input.member)))
      """)
      val mismatching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        command[Borrow]("Peek").reads(input => (loans = Loans.of(input.shelf)))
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
    test("older versions are declared newest first, each upcast to the next, contiguously down to 1"):
      val contiguous = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(event("Moved", version = 3)(location).upcastFrom(2, location)(data => data).upcastFrom(1, location)(data => data))
      """)
      val skipped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 3)(location).upcastFrom(1, location)(data => data)
      """)
      val ascending = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 3)(location).upcastFrom(1, location)(data => data).upcastFrom(2, location)(data => data)
      """)
      val newer = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 2)(location).upcastFrom(2, location)(data => data)
      """)
      assertTrue(
        contiguous.isEmpty,
        messages(
          skipped
        ) == "Version 1 isn't the one before version 3: older versions are declared newest first, down to 1",
        ascending.nonEmpty,
        newer.nonEmpty
      )
    ,
    test("an event type whose versions don't reach down to 1 can't be used"):
      val complete = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val moved = event("Moved", version = 2)(location).tags(event => Shelf.of(event.shelf)).upcastFrom(1, location)(data => data)
        Events(moved)
        Shelves.on(moved)((state, _) => state)
        moved(Location(ShelfId("a")))
      """)
      val events = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(event("Moved", version = 3)(location).upcastFrom(2, location)(data => data))
      """)
      val projection = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Shelves.on(event("Moved", version = 2)(location).tags(event => Shelf.of(event.shelf)))((state, _) => state)
      """)
      val emitted = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 2)(location)(Location(ShelfId("a")))
      """)
      assertTrue(complete.isEmpty, events.nonEmpty, projection.nonEmpty, emitted.nonEmpty)
    ,
    test("a version is a positive literal, never computed"):
      val positive = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        Events(event("Moved", version = 1)(location))
      """)
      val zero = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 0)(location)
      """)
      val computed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val version: Int = 2
        event("Moved", version = version)(location)
      """)
      assertTrue(positive.isEmpty, zero.nonEmpty, computed.nonEmpty)
    ,
    test("an upcaster turns the older version's data into the next one's, and may read the envelope"):
      val typed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent
        event("Moved", version = 2)(location).upcastFrom(1, JsonComponent.field("shelf", shelfId).toRecord)(shelf => Location(shelf))
      """)
      val recorded = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        event("Moved", version = 2)(location)
          .upcastFrom(1, location)((version1, recorded) => recorded.metadata.member.fold(version1)(_ => version1))
      """)
      val mistyped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent
        event("Moved", version = 2)(location).upcastFrom(1, JsonComponent.field("shelf", shelfId).toRecord)(shelf => shelf)
      """)
      assertTrue(typed.isEmpty, recorded.isEmpty, mistyped.nonEmpty)
    ,
    test("no two commands of an event model share a name"):
      val distinct = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(events, commands = (borrow, move))
      """)
      val duplicate = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(events, commands = (borrow, command[Borrow]("Borrow").decide((_, _, _, _) => Right(Accept(Nil, ())))))
      """)
      assertTrue(distinct.isEmpty, messages(duplicate) == "Two commands are named Borrow")
    ,
    test("the commands of an event model only emit event types of its event set"):
      val contained = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(Events(shelfBuilt, borrowed, joined, bookMoved, returned), commands = (borrow, move))
      """)
      val missing = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        EventModel("Library")(Events(shelfBuilt, borrowed, joined, returned), commands = (borrow, move))
      """)
      assertTrue(
        contained.isEmpty,
        messages(missing).startsWith(
          "The command (\"Move\" : String) emits an event type the event set doesn't contain"
        )
      )
    ,
    test("a claim selects the value and the holder through paths of their tag types' values"):
      val typed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Lockers", value = Locker, holder = Member).claimedBy(lockerTaken)(value = _.locker, holder = _.member)
      """)
      val value = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Lockers", value = Locker, holder = Member).claimedBy(lockerTaken)(value = _.member, holder = _.member)
      """)
      val holder = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Lockers", value = Locker, holder = Member).claimedBy(lockerTaken)(value = _.locker, holder = _.locker)
      """)
      val scoped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Labels", value = (Label, Shelf), holder = Book).claimedBy(bookLabelled)(value = event => (event.label, event.shelf), holder = _.book)
      """)
      val swapped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Labels", value = (Label, Shelf), holder = Book).claimedBy(bookLabelled)(value = event => (event.shelf, event.label), holder = _.book)
      """)
      val byHolder = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Lockers", value = Locker, holder = Member).releasedBy(memberLeft)(holder = _.member)
      """)
      assertTrue(
        typed.isEmpty,
        value.nonEmpty,
        holder.nonEmpty,
        scoped.isEmpty,
        swapped.nonEmpty,
        byHolder.isEmpty
      )
    ,
    test("a constraint's value is made of valued tag types, or of one bare tag type"):
      val valued = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        unique("Shelved", value = Shelf, holder = Member)
      """)
      val bare = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        atLeastOne("Librarians", value = Librarian, holder = Member)
      """)
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        unique("Shelved", value = "Shelf", holder = Member)
      """)
      assertTrue(valued.isEmpty, bare.isEmpty, other.nonEmpty)
    ,
    test("a subject is one of the valued tag types that a constraint's value is made of, alone or in a tuple"):
      val alone = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        val Loan = unique("Loan", value = Member, holder = Shelf)
          .claimedBy(borrowed)(value = _.member, holder = _.location.shelf)
          .rejects("MemberHasLoan")
        val reading = command[Joined]("Join")
          .reads(input => (shelf = Loan.holder.of(input.member)))
          .decide((_, state, _, _) => Right(Accept(Nil, state.shelf)))
        val rejected = Loan.rejection(Held(MemberId("ada"), ShelfId("front")))
      """)
      val first = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        val Loan = unique("Loan", value = (Member, Shelf), holder = Book)
          .claimedBy(borrowed)(value = event => (event.member, event.location.shelf), holder = _.book)
          .rejects("MemberHasLoan")
        val rejected = Loan.rejection(Held((MemberId("ada"), ShelfId("front")), BookId("1")))
      """)
      val second = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        atLeastOne("Loan", value = (Shelf, Member), holder = Book)
          .claimedBy(borrowed)(value = event => (event.location.shelf, event.member), holder = _.book)
      """)
      val third = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Loan", value = (Shelf, Label, Member), holder = Book)
      """)
      val swapped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        unique("Loan", value = (Member, Shelf), holder = Book)
          .claimedBy(borrowed)(value = event => (event.location.shelf, event.member), holder = _.book)
      """)
      assertTrue(alone.isEmpty, first.isEmpty, second.isEmpty, third.isEmpty, swapped.nonEmpty)
    ,
    test("at least one is declared as at most one is, and the one value of a bare tag type is claimed without a path"):
      val valued = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        atLeastOne("Curators", value = Shelf, holder = Member)
          .claimedBy(curatorAssigned)(value = _.shelf, holder = _.member)
          .releasedBy(curatorRemoved)(value = _.shelf, holder = _.member)
          .releasedBy(memberResigned)(holder = _.member)
          .rejects("LastCurator")
      """)
      val bare = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        atLeastOne("Librarians", value = Librarian, holder = Member).claimedBy(librarianHired)(holder = _.member)
      """)
      val unvalued = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        atLeastOne("Curators", value = Shelf, holder = Member).claimedBy(curatorAssigned)(holder = _.member)
      """)
      val path = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        atLeastOne("Librarians", value = Librarian, holder = Member).claimedBy(librarianHired)(value = _.member, holder = _.member)
      """)
      assertTrue(valued.isEmpty, bare.isEmpty, unvalued.nonEmpty, path.nonEmpty)
    ,
    test("a command's result includes the rejections of the at-least-one constraints its emitted releases break"):
      val released = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        val result: Either[Rejected.Of["LastLibrarian", Held[Unit, MemberId]], Accept["LibrarianDismissed", Unit]] =
          Interpreter.decide(model)(dismiss)(LibrarianDismissed(MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      val both = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        val result: Either[
          Rejected.Of["LastLibrarian", Held[Unit, MemberId]] | Rejected.Of["LastCurator", Held[ShelfId, MemberId]],
          Accept["MemberResigned", Unit]
        ] = Interpreter.decide(model)(resign)(MemberResigned(MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      val claimed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Staff.*
        val result: Either[Nothing, Accept["LibrarianHired", Unit]] =
          Interpreter.decide(model)(hire)(LibrarianHired(MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      assertTrue(released.isEmpty, both.isEmpty, claimed.isEmpty)
    ,
    test("a command's result includes the rejections of the constraints its emitted claims are guarded by"):
      val guarded = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        val result: Either[Rejected.Of["LockerOccupied", Held[LockerId, MemberId]], Accept["LockerTaken", Unit]] =
          Interpreter.decide(model)(take)(Take(LockerId("blue"), MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      val unguarded = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        val result: Either[Nothing, Accept["MemberLeft", Unit]] =
          Interpreter.decide(model)(leave)(MemberLeft(MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      val scoped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        val result: Either[Rejected.Of["LabelTaken", Held[(LabelText, ShelfId), BookId]], Accept["BookLabelled", Unit]] =
          Interpreter.decide(model)(label)(BookLabelled(BookId("1"), ShelfId("front"), LabelText("A1")), NamedTuple.Empty, Author(None), Nil)
      """)
      val unlisted = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        val result: Either[Nothing, Accept["LockerTaken", Unit]] =
          Interpreter.decide(model)(take)(Take(LockerId("blue"), MemberId("alice")), NamedTuple.Empty, Author(None), Nil)
      """)
      assertTrue(guarded.isEmpty, unguarded.isEmpty, scoped.isEmpty, unlisted.nonEmpty)
    ,
    test("no two constraints of an event model share a name"):
      val distinct = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        EventModel("Lockers")(Lockers.events, constraints = (Occupancy, Labels), commands = take)
      """)
      val duplicate = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Lockers.*
        EventModel("Lockers")(Lockers.events, constraints = (Occupancy, unique("Occupancy", value = Locker, holder = Member).rejects("Taken")), commands = take)
      """)
      assertTrue(distinct.isEmpty, messages(duplicate) == "Two constraints are named Occupancy")
    ,
    test("an equality lookup compares a field of the state with an argument of the field's type"):
      val matching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val byLoans = lookup(state => Equal(state.loans, int)).list
      """)
      val mismatching = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val byLoans = lookup(state => Equal(state.loans, shelfId)).list
      """)
      val computed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val byLoans = lookup(state => Equal(state.loans + 1, int)).list
      """)
      assertTrue(matching.isEmpty, mismatching.nonEmpty, computed.nonEmpty)
    ,
    test("a lookup path through an Option compares with an argument of the type inside it"):
      val leaf = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val lastAt = lookup(state => Equal(state.last, location)).list
      """)
      val through = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val lastAt = lookup(state => Equal(state.last.present.shelf, shelfId)).list
      """)
      val optional = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val path: Path[Visits, Option[ShelfId]] = Path.root[Visits].last.present.shelf
      """)
      assertTrue(leaf.isEmpty, through.isEmpty, optional.isEmpty)
    ,
    test("a lookup is a member of its read model, typed by its arguments and its answer"):
      val single = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val lastAt = lookup(state => Equal(state.last.present.shelf, shelfId)).single
          val byBoth = lookup(state => (Equal(state.last.present.shelf, shelfId), Equal(state.loans, int))).list
        val one: Lookup["Visiting", MemberId, Visits, ShelfId, Option] = Visited.lastAt
        val both: Lookup["Visiting", MemberId, Visits, (ShelfId, Int), List] = Visited.byBoth
      """)
      val unknown = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val lastAt = lookup(state => Equal(state.last.present.shelf, shelfId)).single
        val byLoans = Visited.byLoans
      """)
      assertTrue(single.isEmpty, unknown.nonEmpty)
    ,
    test("a range lookup takes the bounds of the field's type, and a membership lookup one of its elements"):
      val typed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        val Shelved = projection("Shelved", by = Shelf)(Set.empty[MemberId]).on(borrowed)((members, event) => members + event.data.member)
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val loansWithin = lookup(state => Range(state.loans, int)).list
          val shelvedWithin = lookup(state => Range(state.last.present.shelf, shelfId)).list
        object Members extends ReadModel(Shelved, memberIds, version = 1, Inline):
          val holding = lookup(state => Contains(state, memberId)).list
        val within: Lookup["Visiting", MemberId, Visits, Bounds[Int], List] = Visited.loansWithin
        val shelved: Lookup["Visiting", MemberId, Visits, Bounds[ShelfId], List] = Visited.shelvedWithin
        val holding: Lookup["Shelved", ShelfId, Set[MemberId], MemberId, List] = Members.holding
      """)
      val element = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        val Shelved = projection("Shelved", by = Shelf)(Set.empty[MemberId]).on(borrowed)((members, event) => members + event.data.member)
        object Members extends ReadModel(Shelved, memberIds, version = 1, Inline):
          val holding = lookup(state => Contains(state, shelfId)).list
      """)
      assertTrue(typed.isEmpty, element.nonEmpty)
    ,
    test("an ordering takes no argument, and a lookup has any number of them, between its filters or after them"):
      val ordered = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val mostLoans = lookup(state => Descending(state.loans, int)).paged
          val atByLoans = lookup(state => (Equal(state.last.present.shelf, shelfId), Ascending(state.loans, int))).list
          val byShelf = lookup(state => (Ascending(state.last.present.shelf, shelfId), Range(state.loans, int))).paged
        val most: Lookup["Visiting", MemberId, Visits, Unit, Paged] = Visited.mostLoans
        val at: Lookup["Visiting", MemberId, Visits, ShelfId, List] = Visited.atByLoans
        val shelf: Lookup["Visiting", MemberId, Visits, Bounds[Int], Paged] = Visited.byShelf
      """)
      val several = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val sorted = lookup(state => (Ascending(state.loans, int), Descending(state.last.present.shelf, shelfId))).list
          val sortedWithin = lookup(state =>
            (
              Descending(state.loans, int),
              Range(state.loans, int),
              Ascending(state.last.present.shelf, shelfId),
              Equal(state.last.present.shelf, shelfId),
              Ascending(state.loans, int)
            )
          ).paged
        val sorted: Lookup["Visiting", MemberId, Visits, Unit, List] = Visited.sorted
        val within: Lookup["Visiting", MemberId, Visits, (Bounds[Int], ShelfId), Paged] = Visited.sortedWithin
      """)
      assertTrue(ordered.isEmpty, several.isEmpty)
    ,
    test("a nearness lookup orders by distance, so it takes no other ordering, and takes its circle as an argument"):
      val near = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Spot(loans: Int, place: Option[Point])
        val spot = (field("loans", int) :* field("place", Point.schema).nullable).to[Spot]
        val Spots = projection("Spots", by = Member)(Spot(0, None)).on(borrowed)((spot, _) => spot)
        object Spotted extends ReadModel(Spots, spot, version = 1, Inline):
          val near = lookup(state => (Equal(state.loans, int), Near(state.place))).paged
        val arguments: Lookup.Arguments[(Equal[Spot, Int], Near[Spot])] = (1, Circle(Point(52.5, 13.4), 1000))
      """)
      val before = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Spot(loans: Int, place: Option[Point])
        val spot = (field("loans", int) :* field("place", Point.schema).nullable).to[Spot]
        val Spots = projection("Spots", by = Member)(Spot(0, None)).on(borrowed)((spot, _) => spot)
        object Spotted extends ReadModel(Spots, spot, version = 1, Inline):
          val mixed = lookup(state => (Near(state.place), Ascending(state.loans, int))).list
      """)
      val after = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Spot(loans: Int, place: Option[Point])
        val spot = (field("loans", int) :* field("place", Point.schema).nullable).to[Spot]
        val Spots = projection("Spots", by = Member)(Spot(0, None)).on(borrowed)((spot, _) => spot)
        object Spotted extends ReadModel(Spots, spot, version = 1, Inline):
          val mixed = lookup(state => (Descending(state.loans, int), Equal(state.loans, int), Near(state.place))).paged
      """)
      val twice = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Spot(loans: Int, place: Option[Point])
        val spot = (field("loans", int) :* field("place", Point.schema).nullable).to[Spot]
        val Spots = projection("Spots", by = Member)(Spot(0, None)).on(borrowed)((spot, _) => spot)
        object Spotted extends ReadModel(Spots, spot, version = 1, Inline):
          val mixed = lookup(state => (Near(state.place), Near(state.place))).list
      """)
      val refused = "A lookup with a Near orders its rows by distance alone, so it takes no other ordering"
      assertTrue(near.isEmpty, messages(before) == refused, messages(after) == refused, messages(twice) == refused)
    ,
    test("a lookup of what is due takes the time after its filters' arguments, and is told apart from any other"):
      val due = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        final case class Task(priority: Int, topics: List[String], at: Instant)
        def tasks(projection: Projection["Tasks", Task, MemberId, ?, Author], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val byTime = lookup(_ => EmptyTuple).due(task => task.at)
            val byPriority = lookup(task => Descending(task.priority, int)).due(task => task.at)
            val filtered = lookup(task =>
              (Contains(task.topics, string).optional, Descending(task.priority, int), Equal(task.priority, int))
            ).due(task => task.at)
          val byTime: Lookup.Due["Tasks", MemberId, Task, Instant, Delivery.Inline.type] = Tasks.byTime
          val byPriority: Lookup.Due["Tasks", MemberId, Task, Instant, Delivery.Inline.type] = Tasks.byPriority
          val filtered: Lookup.Due["Tasks", MemberId, Task, (Option[String], Int, Instant), Delivery.Inline.type] = Tasks.filtered
          val paged: Lookup["Tasks", MemberId, Task, Instant, Paged] = Tasks.byPriority
      """)
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val mostLoans = lookup(state => Descending(state.loans, int)).paged
        val due: Lookup.Due["Visiting", MemberId, Visits, Unit, Delivery.Inline.type] = Visited.mostLoans
      """)
      assertTrue(messages(due) == "", messages(other).contains("Required: io.taig.grimm.Lookup.Due["))
    ,
    test("a lookup of what is due orders by an instant that every row has, last, and not beside a nearness"):
      val required = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        final case class Task(priority: Int, at: Instant)
        def tasks(projection: Projection["Tasks", Task, Unit, ?, Any], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val open = lookup(task => Descending(task.priority, int)).due(task => task.at)
      """)
      val optional = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        final case class Task(priority: Int, at: Option[Instant])
        def tasks(projection: Projection["Tasks", Task, Unit, ?, Any], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val open = lookup(task => Descending(task.priority, int)).due(task => task.at)
      """)
      val within = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        final case class Task(priority: Int, at: Instant)
        def tasks(projection: Projection["Tasks", Task, Unit, ?, Any], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val open = lookup(_ => EmptyTuple).due(task => (task.at, Descending(task.priority, int)))
      """)
      val after = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        final case class Task(priority: Int, at: Instant)
        def tasks(projection: Projection["Tasks", Task, Unit, ?, Any], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val open = lookup(_ => EmptyTuple).due(task => task.at).lookup(task => Descending(task.priority, int))
      """)
      val near = typeCheckErrors("""
        import java.time.Instant
        final case class Task(place: Point, at: Instant)
        def tasks(projection: Projection["Tasks", Task, Unit, ?, Any], task: io.taig.otter.Json[Task]) =
          object Tasks extends ReadModel(projection, task, version = 1, Inline):
            val open = lookup(task => Near(task.place)).due(task => task.at)
      """)
      assertTrue(
        messages(required) == "",
        messages(optional).contains("Required: io.taig.grimm.Path[Task, java.time.Instant]"),
        messages(within).contains("Required: io.taig.grimm.Path[Task, java.time.Instant]"),
        messages(after).contains("value lookup is not a member of io.taig.grimm.Lookup.Due["),
        messages(near) == "A lookup with a Near orders its rows by distance alone, so it takes no other ordering"
      )
    ,
    test("a filter that can be left out takes an option of its argument, and nearness can't be left out"):
      val omissible = typeCheckErrors("""
        import Fixture.*
        import io.taig.otter.component.JsonComponent.*
        import java.time.Instant
        case class Talk(shelf: ShelfId, loans: Int, topics: List[String], slot: Slot)
        case class Slot(start: Instant, end: Instant)
        def filters(state: Path[Talk, Talk]) = (
          Equal(state.shelf, shelfId).optional,
          Range(state.loans, int).optional,
          Contains(state.topics, string).optional,
          Overlaps(state.slot)(_.start, _.end).optional,
          Equal(state.loans, int),
          Ascending(state.loans, int)
        )
        val arguments: Lookup.Arguments[(
          Lookup.Optional[Talk, ShelfId],
          Lookup.Optional[Talk, Bounds[Int]],
          Lookup.Optional[Talk, String],
          Lookup.Optional[Talk, Bounds[Instant]],
          Equal[Talk, Int],
          Ascending[Talk]
        )] = (Some(ShelfId("front")), None, Some("scala"), None, 1)
        object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
          val loansWithin = lookup(state => Range(state.loans, int).optional).list
          val lastAt = lookup(state => (Equal(state.last.present.shelf, shelfId).optional, Equal(state.loans, int))).single
        val within: Lookup["Visiting", MemberId, Visits, Option[Bounds[Int]], List] = Visited.loansWithin
        val last: Lookup["Visiting", MemberId, Visits, (Option[ShelfId], Int), Option] = Visited.lastAt
      """)
      val near = typeCheckErrors("""
        import Fixture.*
        case class Spot(place: Point)
        def filter(state: Path[Spot, Spot]) = Near(state.place).optional
      """)
      val twice = typeCheckErrors("""
        import Fixture.*
        import io.taig.otter.component.JsonComponent.*
        def filter(state: Path[Visits, Visits]) = Equal(state.loans, int).optional.optional
      """)
      assertTrue(
        omissible.isEmpty,
        messages(near).contains("value optional is not a member of io.taig.grimm.Near"),
        messages(twice).contains("value optional is not a member of io.taig.grimm.Lookup.Optional")
      )
    ,
    test("a lookup by what a row doesn't hold takes a list of elements, and reads nothing but a collection of them"):
      val without = typeCheckErrors("""
        import Fixture.*
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: List[String], shelves: Option[Set[ShelfId]], place: Point)
        def parts(state: Path[Talk, Talk]) =
          (Near(state.place), ContainsNone(state.topics, string), ContainsNone(state.shelves, shelfId).optional)
        val typed: Path[Talk, Talk] => (
          Near[Talk],
          ContainsNone[Talk, String],
          Lookup.Optional[Talk, List[ShelfId]]
        ) = parts
        val arguments: Lookup.Arguments[(
          Near[Talk],
          ContainsNone[Talk, String],
          Lookup.Optional[Talk, List[ShelfId]]
        )] = (Circle(Point(52.5, 13.4), 1000), List("scala", "sql"), None)
        val one: Lookup.Arguments[ContainsNone[Talk, String]] = List("scala")
      """)
      val scalar = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(size: Int)
        def part(state: Path[Talk, Talk]) = ContainsNone(state.size, int)
      """)
      val other = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: List[String])
        def part(state: Path[Talk, Talk]) = ContainsNone(state.topics, int)
      """)
      assertTrue(without.isEmpty, scalar.nonEmpty, other.nonEmpty)
    ,
    test("a lookup by the beginnings of texts takes a list of them, and reads nothing but a collection of texts"):
      val searched = typeCheckErrors("""
        import Fixture.*
        import io.taig.otter.component.JsonComponent.*
        case class Talk(words: List[String], shelves: Option[Set[ShelfId]], title: String)
        def parts(state: Path[Talk, Talk]) =
          (StartsWith(state.words, string), StartsWith(state.shelves, shelfId), Ascending(state.title, string))
        val typed: Path[Talk, Talk] => (StartsWith[Talk, String], StartsWith[Talk, ShelfId], Ascending[Talk]) = parts
        val arguments: Lookup.Arguments[(StartsWith[Talk, String], StartsWith[Talk, ShelfId], Ascending[Talk])] =
          (List("intro", "sca"), List(ShelfId("fr")))
        val one: Lookup.Arguments[StartsWith[Talk, String]] = List("intro", "sca")
        def omissible(state: Path[Talk, Talk]): Lookup.Optional[Talk, List[String]] =
          StartsWith(state.words, string).optional
      """)
      val numbers = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(ratings: List[Int])
        def part(state: Path[Talk, Talk]) = StartsWith(state.ratings, int)
      """)
      val text = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(title: String)
        def part(state: Path[Talk, Talk]) = StartsWith(state.title, string)
      """)
      assertTrue(searched.isEmpty, numbers.nonEmpty, text.nonEmpty)
    ,
    test("a lookup counts its rows by the elements of a set, with the highest value beside each count if asked"):
      val counted = typeCheckErrors("""
        import Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Read(topics: Set[String], shelves: Option[Set[ShelfId]], loans: Int, last: Option[ShelfId])
        val topics = collection.list(string).to[Set[String]]
        val shelves = collection.list(shelfId).to[Set[ShelfId]]
        val read = (field("topics", topics) :* field("shelves", shelves).nullable :* field("loans", int) :*
          field("last", shelfId).nullable).to[Read]
        val Reading = projection("Reading", by = Member)(Read(Set.empty, None, 0, None)).on(borrowed)((read, _) => read)
        object Readings extends ReadModel(Reading, read, version = 1, Inline):
          val perTopic = lookup(state => Equal(state.loans, int)).counted(state => Per(state.topics, string))
          val perShelf = lookup(_ => EmptyTuple).counted(state => Per(state.shelves, shelfId).highest(state.loans, int))
          val latest = lookup(state => (Equal(state.loans, int), Contains(state.topics, string).optional))
            .counted(state => Per(state.topics, string).highest(state.last, shelfId))
        type Counted[A, E, C] = Lookup["Reading", MemberId, Read, A, Lookup.Counted[E, C]]
        val perTopic: Counted[Int, String, Long] = Readings.perTopic
        val perShelf: Counted[Unit, ShelfId, (count: Long, highest: Option[Int])] = Readings.perShelf
        val latest: Counted[(Int, Option[String]), String, (count: Long, highest: Option[ShelfId])] = Readings.latest
      """)
      assertTrue(messages(counted) == "")
    ,
    test("a lookup doesn't count by a collection that may repeat elements, nor by two highest values"):
      val repeating = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: List[String])
        def counting(state: Path[Talk, Talk]) = Per(state.topics, string)
      """)
      val repeatingIfPresent = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: Option[List[String]])
        def counting(state: Path[Talk, Talk]) = Per(state.topics, string)
      """)
      val mistyped = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: Set[String])
        def counting(state: Path[Talk, Talk]) = Per(state.topics, int)
      """)
      val twice = typeCheckErrors("""
        import io.taig.otter.component.JsonComponent.*
        case class Talk(topics: Set[String], size: Int)
        def counting(state: Path[Talk, Talk]) = Per(state.topics, string).highest(state.size, int).highest(state.size, int)
      """)
      assertTrue(
        repeating.nonEmpty,
        repeatingIfPresent.nonEmpty,
        mistyped.nonEmpty,
        messages(twice).contains("value highest is not a member of io.taig.grimm.Per.Highest")
      )
    ,
    test("a lookup that counts its rows takes filters only, nearness among them, and no ordering"):
      val near = typeCheckErrors("""
        import Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        final case class Spot(topics: Set[String], place: Option[Point])
        val topics = collection.list(string).to[Set[String]]
        val spot = (field("topics", topics) :* field("place", Point.schema).nullable).to[Spot]
        val Spots = projection("Spots", by = Member)(Spot(Set.empty, None)).on(borrowed)((spot, _) => spot)
        object Spotted extends ReadModel(Spots, spot, version = 1, Inline):
          val perTopicNear = lookup(state => Near(state.place)).counted(state => Per(state.topics, string))
        val counted: Lookup["Spots", MemberId, Spot, Circle, Lookup.Counted[String, Long]] = Spotted.perTopicNear
      """)
      val ordered = typeCheckErrors("""
        import Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        val Shelved = projection("Shelved", by = Shelf)(Set.empty[MemberId]).on(borrowed)((members, _) => members)
        object Members extends ReadModel(Shelved, memberIds, version = 1, Inline):
          val perMember = lookup(state => Ascending(state, memberIds)).counted(state => Per(state, memberId))
      """)
      val between = typeCheckErrors("""
        import Fixture.{*, given}
        import io.taig.otter.component.JsonComponent.*
        val Shelved = projection("Shelved", by = Shelf)(Set.empty[MemberId]).on(borrowed)((members, _) => members)
        object Members extends ReadModel(Shelved, memberIds, version = 1, Inline):
          val perMember = lookup(state => (Contains(state, memberId), Descending(state, memberIds), Equal(state, memberIds)))
            .counted(state => Per(state, memberId))
      """)
      val refused = "A lookup that counts its rows takes filters only, and no ordering"
      assertTrue(messages(near) == "", messages(ordered) == refused, messages(between) == refused)
    ,
    test("an automation is narrowed only by bare tag types that every event type triggering it declares"):
      val declared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        automation("Thank").triggeredBy(donated, (Rare, Gift))
      """)
      val undeclared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        automation("Thank").triggeredBy((donated, borrowed), Rare)
      """)
      assertTrue(
        declared.isEmpty,
        messages(undeclared).startsWith(
          "The event type (\"Borrowed\" : String) doesn't declare every bare tag type the automation is narrowed by, " +
            "(\"Rare\" : String)"
        )
      )
    ,
    test(
      "an automation binds its model into the triggering event's data and builds the input of the command it issues"
    ):
      val bound = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("Notice")
          .triggeredBy(borrowed)
          .reads(Giving)(event => (shelf = event.location.shelf))
          .issues(noticing)((event, state, _) => Option.when(state.shelf.capacity > 0)(Notice(event.data.member, event.data.book)))
          .metadata(_ => automaton)
      """)
      val unbound = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("Notice").triggeredBy(borrowed).reads(Giving)(event => (shelf = event.member))
      """)
      val mistyped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("Notice").triggeredBy(borrowed).issues(noticing)((event, _, _) => Some(event.data.book))
      """)
      assertTrue(bound.isEmpty, unbound.nonEmpty, mistyped.nonEmpty)
    ,
    test("an automation drops rejections, and nothing else"):
      val dropping = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("Notice")
          .triggeredBy(borrowed)
          .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
          .drops(AlreadyNoticed, NoMember)
      """)
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("Notice")
          .triggeredBy(borrowed)
          .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
          .drops(AlreadyNoticed, "NoMember")
      """)
      assertTrue(dropping.isEmpty, other.nonEmpty)
    ,
    test("an automation calls a port, issues a command, or both, and is no automation before it does either"):
      val called = typeCheckErrors("""
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringLoans)
      """)
      val both = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        val noticeRung = automation("NoticeRung")
          .triggeredBy(borrowed)
          .calls(Bell)((event, _) => Some(event.data.book))
          .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
          .metadata(_ => automaton)
        EventModel("Noticing")(Noticing.events, EmptyTuple, noticing, EmptyTuple, noticeRung)
      """)
      val neither = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(Noticing.events, EmptyTuple, EmptyTuple, EmptyTuple, automation("Idle").triggeredBy(borrowed))
      """)
      assertTrue(called.isEmpty, both.isEmpty, neither.nonEmpty)
    ,
    test("an automation calls at most one port, with a request of its type, and reads its response's type"):
      val answered = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        val Catalog = port("Catalog", request = bookId, response = io.taig.otter.component.JsonComponent.boolean)
        automation("NoticeCatalogued")
          .triggeredBy(borrowed)
          .calls(Catalog)((event, _) => Some(event.data.book))
          .issues(noticing)((event, _, catalogued) => Option.when(catalogued)(Notice(event.data.member, event.data.book)))
          .metadata(_ => automaton)
      """)
      val misread = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        val Catalog = port("Catalog", request = bookId, response = io.taig.otter.component.JsonComponent.boolean)
        automation("NoticeCatalogued")
          .triggeredBy(borrowed)
          .calls(Catalog)((event, _) => Some(event.data.book))
          .issues(noticing)((event, _, catalogued) => Option.when(catalogued.isEmpty)(Notice(event.data.member, event.data.book)))
      """)
      val mistyped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("RingLoans").triggeredBy(borrowed).calls(Bell)((event, _) => Some(event.data.member))
      """)
      val twice = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.*
        automation("RingLoans")
          .triggeredBy(borrowed)
          .calls(Bell)((event, _) => Some(event.data.book))
          .calls(Bell)((event, _) => Some(event.data.book))
      """)
      assertTrue(answered.isEmpty, misread.nonEmpty, mistyped.nonEmpty, twice.nonEmpty)
    ,
    test("the automations of an event model are only triggered by event types of its event set"):
      val inside = typeCheckErrors("""
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, noticeLoans)
      """)
      val outside = typeCheckErrors("""
        import io.taig.grimm.Fixture.given
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(Events(noticed), EmptyTuple, noticing, EmptyTuple, noticeLoans)
      """)
      assertTrue(
        inside.isEmpty,
        messages(outside).contains(
          "is triggered by an event type the event set doesn't contain: (\"Borrowed\" : String)"
        )
      )
    ,
    test("no two automations of an event model share a name"):
      val distinct = typeCheckErrors("""
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, (noticeLoans, noticeRareGifts))
      """)
      val duplicate = typeCheckErrors("""
        import io.taig.grimm.Noticing.*
        EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, (noticeLoans, noticeLoans))
      """)
      assertTrue(distinct.isEmpty, messages(duplicate).contains("automations"))
  )
