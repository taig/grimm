package io.taig.grimm

import io.taig.grimm.Clubs.*
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Lockers.Book
import io.taig.otter.component.JsonComponent.*
import zio.test.*

import scala.compiletime.testing.Error
import scala.compiletime.testing.typeCheckErrors

/** What a declaration that reads in steps refuses at compile time, each mistake against a correct twin.
  *
  * As in [[DeclarationTest]], the incremental compiler doesn't know what the snippets depend on: after changing a
  * declaration, change this file too, or its tests run against the classes it was last compiled with.
  */
object StepsDeclarationTest extends ZIOSpecDefault:
  /** Commands and models that have read their first steps, for the snippets to go on from. */
  val quitting = command("Quitting", input = field("member", memberId).toRecord.to[Quit])
  val member = quitting.reads(input => (member = Belongings.of(input.member)))
  val clubs = member.thenReads(state => (clubs = Rosters.of(state.member.clubs)))
  val named = command("Lending", input = field("book", bookId).toRecord.to[StepsTest.Located])
    .reads(Sharing)(input => (book = input.book))
  val sharing = decisionModel("Sharing", (book = Book))
  val owner = sharing.reads(parameters => (book = Owners.of(parameters.book)))
  val club = owner.thenReads(state => (club = Rosters.of(state.book.club)))

  val joined = decisionModel("Joined", (book = Book, member = Member))
    .reads(parameters => (book = Owners.of(parameters.book), member = Belongings.of(parameters.member)))

  /** Models to nest: one parameter for a club, for an optional one and for a set of them, one for a member, and two for
    * clubs.
    */
  val OfOne = decisionModel("OfOne", (club = Club)).reads(parameters => (roster = Rosters.of(parameters.club)))
  val OfOptional =
    decisionModel("OfOptional", (club = Club.optional)).reads(parameters => (roster = Rosters.of(parameters.club)))
  val OfEach =
    decisionModel("OfEach", (clubs = Club.each)).reads(parameters => (rosters = Rosters.of(parameters.clubs)))
  val OfMember =
    decisionModel("OfMember", (member = Member)).reads(parameters => (member = Belongings.of(parameters.member)))
  val OfTwo = decisionModel("OfTwo", (one = Club, other = Club))
    .reads(parameters => (one = Rosters.of(parameters.one), other = Rosters.of(parameters.other)))

  def messages(errors: List[Error]): String = errors.map(_.message).mkString("\n")

  override def spec: Spec[TestEnvironment, Any] = suite("StepsDeclarationTest")(
    test("a command that reads a named model has no further step, and one that declares its reads has any number"):
      val inline = typeCheckErrors(
        """member.thenReads(state => (clubs = Rosters.of(state.member.clubs))).thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf)))"""
      )
      val model = typeCheckErrors("""named.thenReads(state => (again = Rosters.of(state.book.club)))""")
      assertTrue(
        inline.isEmpty,
        messages(model).startsWith("value thenReads is not a member of io.taig.grimm.Command.Builder")
      )
    ,
    test("a further step comes after the first, which is declared once"):
      val command = typeCheckErrors(
        """quitting.reads(input => (member = Belongings.of(input.member))).thenReads(state => (clubs = Rosters.of(state.member.clubs)))"""
      )
      val commandBefore = typeCheckErrors("""quitting.thenReads(input => (member = Belongings.of(input.member)))""")
      val commandTwice = typeCheckErrors("""member.reads(input => (again = Belongings.of(input.member)))""")
      val commandTwiceNamed = typeCheckErrors("""named.reads(Sharing)(input => (book = input.book))""")
      val model = typeCheckErrors(
        """sharing.reads(parameters => (book = Owners.of(parameters.book))).thenReads(state => (club = Rosters.of(state.book.club)))"""
      )
      val modelBefore = typeCheckErrors("""sharing.thenReads(parameters => (book = Owners.of(parameters.book)))""")
      val modelTwice = typeCheckErrors("""owner.reads(parameters => (again = Owners.of(parameters.book)))""")
      assertTrue(
        command.isEmpty,
        messages(commandBefore).startsWith("value thenReads is not a member of"),
        messages(commandTwice).startsWith("value reads is not a member of"),
        messages(commandTwiceNamed).startsWith("value reads is not a member of"),
        model.isEmpty,
        messages(modelBefore).startsWith("value thenReads is not a member of"),
        modelTwice.nonEmpty
      )
    ,
    test("a step's entry doesn't repeat the name of one in any step before it"):
      val command = typeCheckErrors("""clubs.thenReads(state => (again = Rosters.of(state.member.clubs)))""")
      val before = typeCheckErrors("""member.thenReads(state => (member = Rosters.of(state.member.clubs)))""")
      val further = typeCheckErrors(
        """clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf), member = Rosters.of(state.member.clubs)))"""
      )
      val model = typeCheckErrors("""club.thenReads(state => (book = Rosters.of(state.book.club)))""")
      assertTrue(
        command.isEmpty,
        messages(before) == "Two reads are named member",
        messages(further) == "Two reads are named member",
        messages(model) == "Two reads are named book"
      )
    ,
    test("a model is nested in a step of a decision model, and never in one of a command"):
      val model = typeCheckErrors("""club.thenReads(state => (nested = OfOne((club = state.book.club))))""")
      val first = typeCheckErrors("""quitting.reads(input => (nested = OfMember((member = input.member))))""")
      val step = typeCheckErrors("""member.thenReads(state => (nested = OfEach((clubs = state.member.clubs))))""")
      assertTrue(
        model.isEmpty,
        first.nonEmpty,
        step.nonEmpty
      )
    ,
    test("a step only selects fields, and computes nothing"):
      val selected = typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.clubs)))""")
      val size = typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.clubs.size)))""")
      val head = typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.clubs.head)))""")
      val added =
        typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.clubs + ClubId("chess"))))""")
      val filtered =
        typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.clubs.filter(_ => true))))""")
      val constant = typeCheckErrors("""member.thenReads(_ => (clubs = Rosters.of(ClubId("chess"))))""")
      val constants = typeCheckErrors("""member.thenReads(_ => (clubs = Rosters.of(Set(ClubId("chess")))))""")
      val alternative =
        typeCheckErrors("""club.thenReads(state => (again = Rosters.of(state.book.club.getOrElse(ClubId("chess")))))""")
      assertTrue(
        selected.isEmpty,
        size.nonEmpty,
        head.nonEmpty,
        added.nonEmpty,
        filtered.nonEmpty,
        constant.nonEmpty,
        constants.nonEmpty,
        alternative.nonEmpty
      )
    ,
    test("each selects a field of everything in a collection, and lets nothing else through"):
      val selected = typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf)))""")
      val mapped =
        typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.map(_.shelf))))""")
      val filtered = typeCheckErrors(
        """clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.filter(_ => true).shelf)))"""
      )
      val computedFirst =
        typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.values.each.shelf)))""")
      val computedLast =
        typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf.flatten)))""")
      val method = typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.each.copy())))""")
      val one =
        typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs(ClubId("chess")).shelf)))""")
      val missing = typeCheckErrors("""clubs.thenReads(state => (shelves = Shelves.of(state.clubs.shelf)))""")
      val notSeveral = typeCheckErrors("""member.thenReads(state => (clubs = Rosters.of(state.member.each.clubs)))""")
      assertTrue(
        selected.isEmpty,
        mapped.nonEmpty,
        filtered.nonEmpty,
        computedFirst.nonEmpty,
        computedLast.nonEmpty,
        method.nonEmpty,
        one.nonEmpty,
        missing.nonEmpty,
        messages(notSeveral).contains("value each is not a member of")
      )
    ,
    test("what is optional is selected through with present, also before each"):
      val optional = typeCheckErrors("""club.thenReads(state => (shelf = Shelves.of(state.club.present.shelf)))""")
      val each = typeCheckErrors(
        """club.thenReads(state => (memberships = Enrolments.of(state.club.present.memberships))).thenReads(state => (loans = Loans.of(state.memberships.present.each.member)))"""
      )
      val missing = typeCheckErrors("""club.thenReads(state => (shelf = Shelves.of(state.club.shelf)))""")
      val missingEach = typeCheckErrors("""club.thenReads(state => (shelf = Shelves.of(state.club.each.shelf)))""")
      val notOptional = typeCheckErrors("""club.thenReads(state => (again = Rosters.of(state.book.present.club)))""")
      val computed = typeCheckErrors("""club.thenReads(state => (shelf = Shelves.of(state.club.present.shelf.get)))""")
      assertTrue(
        optional.isEmpty,
        each.isEmpty,
        missing.nonEmpty,
        messages(missingEach).contains("value each is not a member of"),
        messages(notOptional).contains("value present is not a member of"),
        computed.nonEmpty
      )
    ,
    test("a step reads by a value of the read's own tag type"):
      val one = typeCheckErrors("""owner.thenReads(state => (club = Rosters.of(state.book.club)))""")
      val optional = typeCheckErrors("""owner.thenReads(state => (club = Shelves.of(state.book.club)))""")
      val each = typeCheckErrors("""member.thenReads(state => (clubs = Shelves.of(state.member.clubs)))""")
      val holder =
        typeCheckErrors("""club.thenReads(state => (holder = Reservations.holder.of(state.club.present.shelf)))""")
      val holderOptional =
        typeCheckErrors("""club.thenReads(state => (holder = Reservations.holder.of(state.book.club)))""")
      assertTrue(
        one.isEmpty,
        messages(optional).contains("holds no key of the tag type (\"Shelf\" : String)"),
        messages(each).contains("holds no key of the tag type (\"Shelf\" : String)"),
        holder.isEmpty,
        holderOptional.nonEmpty
      )
    ,
    test(
      "a nested model is bound to several values once at most, and an optional parameter and one of each as declared"
    ):
      val one = typeCheckErrors(
        """joined.thenReads(state => (two = OfTwo(one = state.book.club, other = state.member.clubs)))"""
      )
      val both = typeCheckErrors(
        """joined.thenReads(state => (two = OfTwo(one = state.member.clubs, other = state.member.clubs)))"""
      )
      val optional = typeCheckErrors("""club.thenReads(state => (nested = OfOptional((club = state.book.club))))""")
      val optionalByEach =
        typeCheckErrors("""joined.thenReads(state => (nested = OfOptional((club = state.member.clubs))))""")
      val each = typeCheckErrors("""joined.thenReads(state => (nested = OfEach((clubs = state.member.clubs))))""")
      val eachByOptional = typeCheckErrors("""club.thenReads(state => (nested = OfEach((clubs = state.book.club))))""")
      assertTrue(
        one.isEmpty,
        both.nonEmpty,
        optional.isEmpty,
        optionalByEach.nonEmpty,
        each.isEmpty,
        eachByOptional.nonEmpty
      )
  )
