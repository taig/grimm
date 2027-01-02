package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JavaTimeComponent
import io.taig.otter.component.JsonComponent
import zio.test.*

import java.time.Instant
import scala.compiletime.testing.typeCheckErrors

/** What a read model declared as an object is, and what such a declaration refuses at compile time.
  *
  * As in [[DeclarationTest]], the snippets are strings, so change this file too after changing a declaration. The type
  * of a `lazy val` or a `var` in one is written out, because a snippet is expanded while its types are still inferred,
  * when neither can be told from a `val`.
  */
object ReadModelTest extends ZIOSpecDefault:
  import DeclarationTest.messages
  import Fixture.{*, given}
  import JsonComponent.*

  val Borrowing = projection("Borrowing", by = global)(0).on(borrowed)((count, _) => count + 1)

  /** Who borrowed books from each shelf. */
  val Borrowers = projection("Borrowers", by = Shelf)(Set.empty[MemberId])
    .on(borrowed)((members, event) => members + event.data.member)

  object Visited extends ReadModel(Visiting, visits, version = 1, Inline):
    val lastAt = lookup(state => Equal(state.last.present.shelf, shelfId)).list
    val mostLoans = lookup(state => Descending(state.loans, int)).paged
    val `at-loans` = lookup(state => (Equal(state.last.present.shelf, shelfId), Range(state.loans, int))).single

  object AllBorrowed extends ReadModel(Borrowing, int, version = 2, Async):
    val exactly = lookup(state => Equal(state, int)).single

  object BorrowedFrom extends ReadModel(Borrowers, memberIds, version = 1, Inline):
    val perMember = lookup(state => Contains(state, memberId).optional).counted(state => Per(state, memberId))

  /** When the last book was borrowed from each shelf, and how many were. */
  final case class Shelved(books: Int, at: Instant)

  val shelved: Json.Record[Shelved] =
    (field("books", int) :* field("at", new JavaTimeComponent[Json.Primitive.Text.Schema] {}.instant)).to[Shelved]

  val Shelving = projection("Shelving", by = Shelf)(Shelved(0, Instant.EPOCH))
    .on(borrowed)((state, event) => Shelved(state.books + 1, event.recorded))

  object Inspected extends ReadModel(Shelving, shelved, version = 1, Inline):
    val byBooks = lookup(state => (Range(state.books, int), Descending(state.books, int))).due(state => state.at)

  /** The start of a snippet that declares the read model `Named`, whose members follow. */
  inline val named = """
    import io.taig.grimm.Fixture.{*, given}
    import io.taig.otter.component.JsonComponent.*
    object Named extends ReadModel(Visiting, visits, version = 1, Inline):
      """

  /** The message for a lookup that isn't declared as a `val` of its read model's object. */
  val misplaced: String = "A lookup is declared as a val of its read model's object, which it is named after: " +
    "object Directory extends ReadModel(…): val bySlug = lookup(…).single"

  override val spec: Spec[TestEnvironment, Any] = suite("ReadModelTest")(
    test("a read model knows the lookups its object declares, each by its val's name, in their order"):
      assertTrue(
        Visited.lookups.map(_.name) == List("lastAt", "mostLoans", "at-loans"),
        Visited.lookups.forall(_.readModel eq Visited),
        AllBorrowed.lookups.map(_.name) == List("exactly")
      )
    ,
    test("a lookup is typed by its read model, its arguments and its answer, and says how it answers"):
      val list: Lookup["Visiting", MemberId, Visits, ShelfId, List] = Visited.lastAt
      val paged: Lookup["Visiting", MemberId, Visits, Unit, Paged] = Visited.mostLoans
      val single: Lookup["Visiting", MemberId, Visits, (ShelfId, Bounds[Int]), Option] = Visited.`at-loans`
      val global: Lookup["Borrowing", Unit, Int, Int, Option] = AllBorrowed.exactly
      val counted: Lookup["Borrowers", ShelfId, Set[MemberId], Option[MemberId], Lookup.Counted[MemberId, Long]] =
        BorrowedFrom.perMember
      assertTrue(
        list.answer == Lookup.Answer.Every,
        paged.answer == Lookup.Answer.Pages,
        single.answer == Lookup.Answer.Single,
        global.answer == Lookup.Answer.Single,
        counted.counting.nonEmpty
      )
    ,
    test("a lookup of what is due ends with its instant, both as a filter and as an ordering, and reads it from a row"):
      val due: Lookup.Due["Shelving", ShelfId, Shelved, (Bounds[Int], Instant), Delivery.Inline.type] =
        Inspected.byBooks
      val at = Instant.parse("2024-01-01T12:00:00Z")
      assertTrue(
        due.filters.map(_.kind) == List(Lookup.Kind.Range, Lookup.Kind.Due),
        due.orderings.map(_.kind) == List(Lookup.Kind.Descending, Lookup.Kind.Due),
        due.parts.map(_.path) == List(List("books"), List("at"), List("books")),
        due.due.column.read(Shelved(3, at)) == Some(at),
        due.answer == Lookup.Answer.Pages,
        Inspected.lookups == List(due)
      )
    ,
    test("an event model takes read models that are objects and values alike"):
      val ShelfStock = readModel(Stock, int, version = 1, Inline)
      val model = EventModel("Library")(
        events,
        constraints = EmptyTuple,
        commands = borrow,
        readModels = (Visited, ShelfStock, AllBorrowed)
      )
      val alone = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Visited)
      val twice = typeCheckErrors("""
        val Same = readModel(Visiting, visits, version = 1, Inline)
        EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = (Visited, Same))
      """)
      assertTrue(
        model.readModels.map(_.id.show) == List("Visiting v1", "Stock v1", "Borrowing v2"),
        model.validate.isEmpty,
        alone.readModels == List(Visited),
        messages(twice) == "Two read models are named Visiting"
      )
    ,
    test("the version of a read model's object is a positive literal"):
      val second = typeCheckErrors("object Named extends ReadModel(Visiting, visits, version = 2, Inline)")
      val zero = typeCheckErrors("object Named extends ReadModel(Visiting, visits, version = 0, Inline)")
      val negative = typeCheckErrors("object Named extends ReadModel(Borrowing, int, version = -1, Inline)")
      val computed = typeCheckErrors("""
        val version = 2
        object Named extends ReadModel(Visiting, visits, version, Inline)
      """)
      assertTrue(
        messages(second) == "",
        messages(zero).contains("A version is a positive literal, but (0 : Int) isn't"),
        messages(negative).contains("A version is a positive literal, but (-1 : Int) isn't"),
        messages(computed).contains("A version is a positive literal, but (version : Int) isn't")
      )
    ,
    test("the version of a read model that is a value is a positive literal"):
      val second = typeCheckErrors("readModel(Visiting, visits, version = 2, Inline)")
      val zero = typeCheckErrors("readModel(Visiting, visits, version = 0, Inline)")
      val negative = typeCheckErrors("readModel(Borrowing, int, version = -1, Inline)")
      val computed = typeCheckErrors("""
        val version = 2
        readModel(Visiting, visits, version, Inline)
      """)
      assertTrue(
        messages(second) == "",
        messages(zero).contains("A version is a positive literal, but (0 : Int) isn't"),
        messages(negative).contains("A version is a positive literal, but (-1 : Int) isn't"),
        messages(computed).contains("A version is a positive literal, but (version : Int) isn't")
      )
    ,
    test("a lookup is declared as a val of its read model's object, and nowhere else"):
      val member = typeCheckErrors(named + "val byLoans = lookup(state => Equal(state.loans, int)).list")
      val method = typeCheckErrors(named + "def byLoans = lookup(state => Equal(state.loans, int)).list")
      val lazily = typeCheckErrors(
        named +
          """lazy val byLoans: Lookup["Visiting", MemberId, Visits, Int, List] =
            lookup(state => Equal(state.loans, int)).list"""
      )
      val variable = typeCheckErrors(
        named +
          """var byLoans: Lookup["Visiting", MemberId, Visits, Int, List] =
            lookup(state => Equal(state.loans, int)).list"""
      )
      val local = typeCheckErrors(
        named +
          """val byLoans =
            val local = lookup(state => Equal(state.loans, int)).list
            local"""
      )
      val statement = typeCheckErrors(named + "lookup(state => Equal(state.loans, int)).list")
      val nested = typeCheckErrors(
        named +
          """object Nested:
            val byLoans = lookup(state => Equal(state.loans, int)).list"""
      )
      assertTrue(
        messages(member) == "",
        messages(method) == misplaced,
        messages(lazily) == misplaced,
        messages(variable) == misplaced,
        messages(local) == misplaced,
        messages(statement) == misplaced,
        messages(nested) == misplaced
      )
    ,
    test(
      "a lookup is declared in the object of its own read model, not in a class, a trait, another object or on a value"
    ):
      val inClass = typeCheckErrors("""
        class Named extends ReadModel(Visiting, visits, version = 1, Inline):
          val byLoans = lookup(state => Equal(state.loans, int)).list
      """)
      val inAbstractClass = typeCheckErrors("""
        abstract class Named extends ReadModel(Visiting, visits, version = 1, Inline):
          val byLoans = lookup(state => Equal(state.loans, int)).list
      """)
      val inTrait = typeCheckErrors("""
        trait Named extends ReadModel["Visiting", Visits, MemberId, Delivery.Inline.type, Author]:
          val byLoans = lookup(state => Equal(state.loans, int)).list
      """)
      val elsewhere = typeCheckErrors("""
        object Elsewhere:
          val byLoans = Visited.lookup(state => Equal(state.loans, int)).list
      """)
      val another = typeCheckErrors("""
        object Another extends ReadModel(Borrowing, int, version = 1, Inline):
          val byLoans = Visited.lookup(state => Equal(state.loans, int)).list
      """)
      val onValue = typeCheckErrors("""
        val byLoans = readModel(Visiting, visits, version = 1, Inline).lookup(state => Equal(state.loans, int)).list
      """)
      assertTrue(
        messages(inClass) == misplaced,
        messages(inAbstractClass) == misplaced,
        messages(inTrait) == misplaced,
        messages(elsewhere) == misplaced,
        messages(another) == misplaced,
        messages(onValue) == misplaced
      )
    ,
    test("no two lookups of a read model share a name, nor take one of its members"):
      val twice = typeCheckErrors(
        named +
          """val byLoans = lookup(state => Equal(state.loans, int)).list
      val byLoans = lookup(state => Descending(state.loans, int)).list"""
      )
      // Scala expects the type of the member that each of these two would override
      val version = typeCheckErrors(named + "val version = lookup(state => Equal(state.loans, int)).list")
      val name = typeCheckErrors(named + "val name = lookup(state => Equal(state.loans, int)).list")
      // Scala alone would take this one, as another overload
      val inherited = typeCheckErrors(named + "val eq = lookup(state => Equal(state.loans, int)).list")
      val shown = typeCheckErrors(named + "val toString = lookup(state => Equal(state.loans, int)).list")
      assertTrue(
        messages(twice).contains("Conflicting definitions"),
        messages(version).startsWith("Found:    io.taig.grimm.Lookup["),
        messages(version).endsWith("Required: Int"),
        messages(name).startsWith("Found:    io.taig.grimm.Lookup["),
        messages(name).endsWith("Required: (\"Visiting\" : String)"),
        messages(inherited) == "A lookup can't be named eq, which is a member of every read model",
        messages(shown) == "A lookup can't be named toString, which is a member of every read model"
      )
    ,
    test("two lookups of a read model with one name are refused where Scala can't see them"):
      object Named extends ReadModel(Visiting, visits, version = 1, Inline):
        val both = (
          lookup(state => Equal(state.loans, int)).list,
          lookup(state => Descending(state.loans, int)).paged
        )
      val model = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Named)
      assertTrue(
        model.validate == List(EventModel.Violation.DuplicateName("readModel:Visiting/lookup:both"))
      )
  )
