package io.taig.grimm

import cats.Id
import cats.data.NonEmptySet
import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Staff.*
import zio.test.*

import java.time.Instant
import java.util.UUID

/** The guard of an at-least-one constraint, as the pure interpreter runs it after `decide`: it fails only if a release
  * leaves a value with no holder.
  */
object AtLeastOneTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val carol: MemberId = MemberId("carol")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")

  val author: Author = Author(member = None)

  /** `emitted` as the store would hand it back: at a position, with an id and a time recorded. */
  def stored(emitted: Emitted[String]*): List[Event[Any, Author]] = emitted.toList.zipWithIndex.map: (event, index) =>
    Event(
      id = new UUID(0, index.toLong),
      eventType = event.eventType.name,
      data = event.data,
      tags = event.tags,
      position = Position(index.toLong + 1),
      recorded = Instant.EPOCH,
      metadata = author
    )

  def deciding[I, Rep, S, E <: String, Rej <: Rejected[String]](
      command: Command[?, I, Rep, S, E, Rej, NamedTuple.Empty, Author],
      input: I,
      history: Emitted[String]*
  ): Either[Rejected[String], Accept[E, Rep]] =
    Interpreter.decide(model)(command)(input, NamedTuple.Empty, author, stored(history*))

  /** The condition `command` appends on, reading from `history`, as a set of items. */
  def condition[I, Rep, S, E <: String, Rej <: Rejected[String]](
      command: Command[?, I, Rep, S, E, Rej, NamedTuple.Empty, Author],
      input: I,
      history: Emitted[String]*
  ): Set[QueryItem] =
    Interpreter
      .execute[Id, model.type, I, Rep, S, E, Rej, NamedTuple.Empty, Author](model)(command)(
        input,
        NamedTuple.Empty,
        author
      )(items => stored(history*).filter(event => items.exists(_.matches(event.eventType, event.tags))))(
        Interpreter.pure
      )
      .toOption
      .flatMap(_.condition)
      .toList
      .flatMap:
        case Query.Items(items) => items.toList
        case Query.All          => Nil
      .toSet

  def hired(member: MemberId): Emitted[String] = librarianHired(LibrarianHired(member))

  def assigned(shelf: ShelfId, member: MemberId): Emitted[String] = curatorAssigned(CuratorAssigned(shelf, member))

  override def spec: Spec[TestEnvironment, Any] = suite("AtLeastOneTest")(
    test("releasing a value another holder still holds is accepted"):
      assertTrue(
        deciding(remove, CuratorRemoved(front, alice), assigned(front, alice), assigned(front, bob)).isRight,
        deciding(dismiss, LibrarianDismissed(alice), hired(alice), hired(bob)).isRight
      )
    ,
    test("releasing the last holder is rejected with the value and that holder"):
      assertTrue(
        deciding(remove, CuratorRemoved(front, alice), assigned(front, alice), assigned(back, bob)) ==
          Left(Curators.rejection(Held(front, alice))),
        deciding(dismiss, LibrarianDismissed(alice), hired(alice)) == Left(Librarians.rejection(Held((), alice)))
      )
    ,
    test("a release of a value nobody holds releases nothing, so nothing fails"):
      assertTrue(
        deciding(remove, CuratorRemoved(front, alice)).isRight,
        deciding(remove, CuratorRemoved(front, alice), assigned(front, bob)).isRight,
        deciding(dismiss, LibrarianDismissed(alice), hired(bob)).isRight
      )
    ,
    test("a claim never breaks the bound"):
      assertTrue(deciding(hire, LibrarianHired(alice)).isRight)
    ,
    test("a release by holder releases every value the holder holds, found through its claims"):
      val history = List(assigned(front, alice), assigned(back, alice), assigned(back, bob), hired(bob))
      val covered = history :+ assigned(front, carol)
      assertTrue(
        deciding(resign, MemberResigned(alice), history*) == Left(Curators.rejection(Held(front, alice))),
        deciding(resign, MemberResigned(alice), covered*).isRight,
        // Bob is the only librarian
        deciding(resign, MemberResigned(bob), covered*) == Left(Librarians.rejection(Held((), bob)))
      )
    ,
    test("a holder another release by holder took the value from no longer counts"):
      val resigned = memberResigned(MemberResigned(bob))
      assertTrue(
        deciding(dismiss, LibrarianDismissed(alice), hired(alice), hired(bob), resigned) ==
          Left(Librarians.rejection(Held((), alice))),
        deciding(remove, CuratorRemoved(front, alice), assigned(front, alice), assigned(front, bob), resigned) ==
          Left(Curators.rejection(Held(front, alice)))
      )
    ,
    test("a release by holder of a non-holder releases nothing"):
      assertTrue(
        deciding(resign, MemberResigned(carol), assigned(front, alice), hired(alice)).isRight,
        deciding(resign, MemberResigned(carol)).isRight
      )
    ,
    test("a value the holder released before counts only the holders it has now"):
      val history = List(
        assigned(front, alice),
        curatorRemoved(CuratorRemoved(front, alice)),
        assigned(front, carol),
        hired(carol)
      )
      assertTrue(deciding(resign, MemberResigned(alice), history*).isRight)
    ,
    test("a replacement passes whether the append removes first or assigns first"):
      def replacing(removeFirst: Boolean) =
        deciding(replace, Replace(front, alice, bob, removeFirst), assigned(front, alice))
      assertTrue(replacing(removeFirst = true).isRight, replacing(removeFirst = false).isRight)
    ,
    test("the condition holds the holder's claims, the released value's items and each holder's release by holder"):
      def byHolder(member: String) =
        QueryItem(NonEmptySet.of("LibrarianDismissed", "MemberResigned"), Set(Tag("Member", member)))
      assertTrue(
        condition(dismiss, LibrarianDismissed(alice), hired(alice), hired(bob)) == Set(
          // Which values alice holds
          QueryItem(NonEmptySet.of("LibrarianHired"), Set(Tag("Member", "alice"))),
          // Who holds the librarian's value
          QueryItem(NonEmptySet.of("LibrarianHired"), Set(Tag("Librarian", None))),
          byHolder("alice"),
          byHolder("bob")
        ),
        // Resigning reads alice's claims under both constraints, then the holders of each value they name
        condition(
          resign,
          MemberResigned(alice),
          hired(alice),
          hired(bob),
          assigned(front, alice),
          assigned(front, bob)
        ) == Set(
          QueryItem(NonEmptySet.of("LibrarianHired"), Set(Tag("Member", "alice"))),
          QueryItem(NonEmptySet.of("CuratorAssigned"), Set(Tag("Member", "alice"))),
          QueryItem(NonEmptySet.of("LibrarianHired"), Set(Tag("Librarian", None))),
          QueryItem(NonEmptySet.of("CuratorAssigned", "CuratorRemoved"), Set(Tag("Shelf", "front"))),
          byHolder("alice"),
          byHolder("bob"),
          QueryItem(NonEmptySet.of("MemberResigned"), Set(Tag("Member", "alice"))),
          QueryItem(NonEmptySet.of("MemberResigned"), Set(Tag("Member", "bob")))
        )
      )
  )
