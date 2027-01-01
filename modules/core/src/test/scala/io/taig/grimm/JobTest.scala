package io.taig.grimm

import zio.test.*

import scala.compiletime.testing.typeCheckErrors

/** What a job is declared with, and what such a declaration refuses at compile time.
  *
  * As in [[DeclarationTest]], the snippets are strings, so change this file too after changing a declaration.
  */
object JobTest extends ZIOSpecDefault:
  import DeclarationTest.messages

  override val spec: Spec[TestEnvironment, Any] = suite("JobTest")(
    test("a job knows its lookup, its port, its two commands, what it drops and its attempts"):
      import Wishing.*
      assertTrue(
        orderBooks.name == "OrderBooks",
        orderBooks.lookup eq OpenWishes.byUrgency,
        orderBooks.port.map(_.name) == Some("Supplier"),
        orderBooks.command eq ordering,
        orderBooks.lastCommand eq denying,
        orderBooks.dropped == List("AlreadyOrdered"),
        orderBooks.attempts == 3,
        remindMembers.port.isEmpty,
        remindMembers.dropped == List("LongAgo"),
        remindMembers.attempts == 1
      )
    ,
    test("a job takes its rows from an inline read model, as an async one could still show a row it is done with"):
      val async = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        object Later extends ReadModel(Reminding, awaiting, version = 1, Async):
          val next = lookup(_ => EmptyTuple).due(member => member.next)
        job("RemindMembers").takes(Later.next)
      """)
      val narrowed = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        import io.taig.otter.component.JsonComponent.*
        object Later extends ReadModel(Wishes, standing, version = 1, Async):
          val byUrgency = lookup(wish => Equal(wish.open, boolean)).due(wish => wish.due)
        job("OrderBooks").takes(Later.byUrgency)(true)
      """)
      val refused =
        "A job takes its rows from an inline read model only: one that is io.taig.grimm.Delivery.Async.type " +
          "could still show a row that the job is done with"
      assertTrue(messages(async) == refused, messages(narrowed) == refused)
    ,
    test("a job takes its rows through a lookup of what is due, and through no other"):
      val paged = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks").takes(OpenWishes.byBook)(BookId("1"))
      """)
      assertTrue(messages(paged).startsWith("None of the overloaded alternatives of method takes in class Named"))
    ,
    test("a job fixes the arguments of its lookup's filters, and never the time"):
      val none = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks")
          .takes(OpenWishes.byUrgency)
          .issues(denying)((row, _, _) => Some(Denial(row.key, row.state.member, row.state.book)))
      """)
      val other = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks").takes(OpenWishes.byUrgency)("open")
      """)
      val time = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks").takes(OpenWishes.byUrgency)((true, java.time.Instant.EPOCH))
      """)
      val several = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        import io.taig.otter.component.JsonComponent.*
        object Pressing extends ReadModel(Wishes, standing, version = 1, Inline):
          val of = lookup(wish =>
            (Equal(wish.open, boolean), Descending(wish.priority, int), Range(wish.priority, int).optional)
          ).due(wish => wish.due)
        job("OrderBooks").takes(Pressing.of)((true, Some(Bounds.above(3))))
      """)
      assertTrue(
        messages(none).startsWith("value issues is not a member of Boolean =>"),
        messages(other) == "Found:    (\"open\" : String)\nRequired: Boolean",
        messages(time) == "Found:    (Boolean, java.time.Instant)\nRequired: Boolean",
        messages(several) == ""
      )
    ,
    test("a job has a command and a last one, and is no job without either"):
      val complete = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.automaton
        import io.taig.grimm.Wishing.*
        val denial = (row: Lookup.Row[WishId, Standing]) => Denial(row.key, row.state.member, row.state.book)
        val deny: Job["Deny", WishId, Standing, EmptyTuple, "Denied", ?, "Denied", ?, Author] = job("Deny")
          .takes(OpenWishes.byUrgency)(true)
          .issues(denying)((row, _, _) => Some(denial(row)))
          .givesUp(attempts = 1)(denying)((row, _) => denial(row))
          .metadata(_ => automaton)
      """)
      val neither = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks").takes(OpenWishes.byUrgency)(true).givesUp(attempts = 3)
      """)
      val called = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks")
          .takes(OpenWishes.byUrgency)(true)
          .calls(Supplier)((row, _) => Some(row.state.book))
          .givesUp(attempts = 3)
      """)
      val endless = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Noticing.automaton
        import io.taig.grimm.Wishing.*
        job("Deny")
          .takes(OpenWishes.byUrgency)(true)
          .issues(denying)((row, _, _) => Some(Denial(row.key, row.state.member, row.state.book)))
          .metadata(_ => automaton)
      """)
      assertTrue(
        messages(complete) == "",
        messages(neither).startsWith("value givesUp is not a member of io.taig.grimm.Job.Taker["),
        messages(called).startsWith("value givesUp is not a member of io.taig.grimm.Job.Calling["),
        messages(endless).startsWith("value metadata is not a member of io.taig.grimm.Job.Issuing[")
      )
    ,
    test("a job's number of attempts is a positive literal"):
      val zero = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("Deny")
          .takes(OpenWishes.byUrgency)(true)
          .issues(denying)((row, _, _) => Some(Denial(row.key, row.state.member, row.state.book)))
          .givesUp(attempts = 0)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
      """)
      assertTrue(messages(zero).startsWith("A job's number of attempts is a positive literal, but (0 : Int) isn't"))
    ,
    test("a job reads by the key of its row and by what its state holds, of the type each is"):
      val declared = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks")
          .takes(OpenWishes.byUrgency)(true)
          .reads(row => (wish = Wishes.of(row.key), orders = Orders.of(row.state.member)))
          .thenReads(state => (next = Reminding.of(state.wish.member)))
          .calls(Supplier)((row, state) => Option.when(state.next.next.isBefore(state.wish.due))(row.state.book))
          .issues(ordering)((row, state, number) => Some(Order(row.key, state.wish.member, row.state.book, number)))
          .drops(AlreadyOrdered, Noticing.NoMember)
      """)
      val mistyped = typeCheckErrors("""
        import io.taig.grimm.Fixture.{*, given}
        import io.taig.grimm.Wishing.*
        job("OrderBooks").takes(OpenWishes.byUrgency)(true).reads(row => (orders = Orders.of(row.key)))
      """)
      assertTrue(
        messages(declared) == "",
        messages(mistyped).startsWith(
          "io.taig.grimm.Wishing.WishId holds no key of the tag type (\"Member\" : String)"
        )
      )
  )
