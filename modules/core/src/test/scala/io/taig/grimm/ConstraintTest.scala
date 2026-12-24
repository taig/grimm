package io.taig.grimm

import cats.Id
import cats.data.NonEmptyList
import cats.data.NonEmptySet
import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Lockers.*
import zio.test.*

import java.time.Instant
import java.util.UUID

/** The constraint guard, as the pure interpreter runs it after `decide`. */
object ConstraintTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val carol: MemberId = MemberId("carol")
  val blue: LockerId = LockerId("blue")
  val red: LockerId = LockerId("red")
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

  def taking(locker: LockerId, member: MemberId, history: Emitted[String]*) =
    Interpreter.decide(model)(take)(Take(locker, member), NamedTuple.Empty, author, stored(history*))

  def swapping(freeFirst: Boolean, history: Emitted[String]*) =
    Interpreter.decide(model)(swap)(Swap(blue, alice, bob, freeFirst), NamedTuple.Empty, author, stored(history*))

  /** The condition `command` appends on, reading from `history`. */
  def condition[I, Rep, S, E <: String, Rej <: Rejected[String]](
      command: Command[?, I, Rep, S, E, Rej, NamedTuple.Empty, Author],
      input: I,
      history: Emitted[String]*
  ): Option[Query] =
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

  def items(query: Option[Query]): List[QueryItem] = query.toList.flatMap:
    case Query.Items(items) => items.toList
    case Query.All          => Nil

  val lockerItem: QueryItem = QueryItem(
    NonEmptySet.of("LockerTaken", "LockerFreed", "LockerHandedOver"),
    Set(Tag("Locker", "blue"))
  )

  override def spec: Spec[TestEnvironment, Any] = suite("ConstraintTest")(
    test("a free value is claimed"):
      assertTrue(taking(blue, alice).isRight, taking(blue, alice, lockerTaken(LockerTaken(red, bob))).isRight)
    ,
    test("a value another holder holds rejects the claim with the value and the holder that holds it"):
      val result = taking(blue, bob, lockerTaken(LockerTaken(blue, alice)))
      assertTrue(result == Left(Occupancy.rejection(Held(blue, alice))))
    ,
    test("re-claiming a value the claimant already holds changes nothing"):
      assertTrue(taking(blue, alice, lockerTaken(LockerTaken(blue, alice))).isRight)
    ,
    test("a released value can be claimed again"):
      assertTrue(
        taking(blue, bob, lockerTaken(LockerTaken(blue, alice)), lockerFreed(LockerFreed(blue, alice))).isRight
      )
    ,
    test("a release by holder frees every value that holder holds, and only that holder's"):
      val left = taking(blue, bob, lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(alice)))
      val other = taking(blue, bob, lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(carol)))
      // Leaving before taking the locker releases nothing that alice takes afterwards
      val earlier = taking(blue, bob, memberLeft(MemberLeft(alice)), lockerTaken(LockerTaken(blue, alice)))
      assertTrue(
        left.isRight,
        other == Left(Occupancy.rejection(Held(blue, alice))),
        earlier == Left(Occupancy.rejection(Held(blue, alice)))
      )
    ,
    test("a handover passes whether the append frees the value first or claims it first"):
      val history = lockerTaken(LockerTaken(blue, alice))
      assertTrue(swapping(freeFirst = true, history).isRight, swapping(freeFirst = false, history).isRight)
    ,
    test("within one event, the release comes before the claim"):
      val handedOver = Interpreter.decide(model)(handOver)(
        HandOver(blue, alice, bob),
        NamedTuple.Empty,
        author,
        stored(lockerTaken(LockerTaken(blue, alice)))
      )
      // Carol still holds it, so the handover from alice leaves two holders
      val held = Interpreter.decide(model)(handOver)(
        HandOver(blue, alice, bob),
        NamedTuple.Empty,
        author,
        stored(lockerTaken(LockerTaken(blue, carol)))
      )
      assertTrue(handedOver.isRight, held == Left(Occupancy.rejection(Held(blue, carol))))
    ,
    test("the bound is checked once, on the holders the whole append leaves"):
      // Bob takes a locker alice still holds, then alice frees it: the final holders are bob alone
      val result = Interpreter.decide(model)(swap)(
        Swap(blue, from = alice, to = bob, freeFirst = false),
        NamedTuple.Empty,
        author,
        stored(lockerTaken(LockerTaken(blue, alice)))
      )
      // Freeing it from someone who doesn't hold it leaves alice and bob
      val wrong = Interpreter.decide(model)(swap)(
        Swap(blue, from = carol, to = bob, freeFirst = true),
        NamedTuple.Empty,
        author,
        stored(lockerTaken(LockerTaken(blue, alice)))
      )
      assertTrue(result.isRight, wrong == Left(Occupancy.rejection(Held(blue, alice))))
    ,
    test("a value of several tag types is matched as all of their tags"):
      def labelling(history: Emitted[String]*) = Interpreter.decide(model)(label)(
        BookLabelled(BookId("2"), front, LabelText("A1")),
        NamedTuple.Empty,
        author,
        stored(history*)
      )
      assertTrue(
        labelling(bookLabelled(BookLabelled(BookId("1"), front, LabelText("A1")))) ==
          Left(Labels.rejection(Held((LabelText("A1"), front), BookId("1")))),
        labelling(bookLabelled(BookLabelled(BookId("1"), back, LabelText("A1")))).isRight,
        labelling(bookLabelled(BookLabelled(BookId("1"), front, LabelText("B2")))).isRight
      )
    ,
    test("a command that emits no claim isn't guarded"):
      val left = Interpreter.decide(model)(leave)(
        MemberLeft(alice),
        NamedTuple.Empty,
        author,
        stored(lockerTaken(LockerTaken(blue, alice)), lockerTaken(LockerTaken(blue, bob)))
      )
      assertTrue(left.isRight)
    ,
    test("the holder read gives the holder still holding the value, if any"):
      def holder(history: Emitted[String]*) = Interpreter.state(claim)(Take(blue, bob), stored(history*)).holder
      assertTrue(
        holder() == None,
        holder(lockerTaken(LockerTaken(blue, alice))) == Some(alice),
        holder(lockerTaken(LockerTaken(blue, alice)), lockerHandedOver(LockerHandedOver(blue, alice, carol))) ==
          Some(carol),
        holder(lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(alice))) == None,
        holder(lockerTaken(LockerTaken(red, alice))) == None
      )
    ,
    test("create-or-find: the holder is found, or the value claimed"):
      def claiming(history: Emitted[String]*) =
        Interpreter.decide(model)(claim)(Take(blue, bob), NamedTuple.Empty, author, stored(history*))
      assertTrue(
        claiming(lockerTaken(LockerTaken(blue, alice))).map(accept => (accept.events, accept.reply)) ==
          Right((Nil, alice)),
        claiming().map(_.reply) == Right(bob)
      )
    ,
    test("the guard's items join the append condition, with a release by holder for each current holder"):
      val held = List(lockerTaken(LockerTaken(blue, alice)))
      val freed = List(lockerTaken(LockerTaken(blue, alice)), lockerFreed(LockerFreed(blue, alice)))
      assertTrue(
        // Alice claims it again, which she may
        items(condition(take, Take(blue, alice), held*)) == List(
          lockerItem,
          // She holds it, so her leaving would change its holders
          QueryItem(NonEmptySet.of("MemberLeft"), Set(Tag("Member", "alice")))
        ),
        // Alice freed it, so her leaving no longer would
        items(condition(take, Take(blue, bob), freed*)) == List(lockerItem),
        items(condition(take, Take(blue, bob))) == List(lockerItem)
      )
    ,
    test("the guard reads only what the decision model doesn't cover, and the condition holds each item once"):
      // The holder read selects what the guard would, so the condition is the model's query
      val claimed = condition(claim, Take(blue, bob))
      assertTrue(
        items(claimed) == List(lockerItem),
        Interpreter.query(claim)(Take(blue, bob)) == Some(Query.Items(NonEmptyList.of(lockerItem)))
      )
    ,
    test("an item covers another that has a subset of its event types and a superset of its tags"):
      val wide = QueryItem(NonEmptySet.of("A", "B"), Set(Tag("Locker", "blue")))
      assertTrue(
        wide.covers(QueryItem(NonEmptySet.of("A"), Set(Tag("Locker", "blue"), Tag("Member", "alice")))),
        wide.covers(wide),
        !wide.covers(QueryItem(NonEmptySet.of("A", "C"), Set(Tag("Locker", "blue")))),
        !wide.covers(QueryItem(NonEmptySet.of("A"), Set(Tag("Member", "alice"))))
      )
  )
