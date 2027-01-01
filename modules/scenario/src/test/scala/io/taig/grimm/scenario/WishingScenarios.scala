package io.taig.grimm.scenario

import io.taig.grimm.Fixture.*
import io.taig.grimm.Noticing.NoMember
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Wishing.*

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/** The fixture's jobs, with scenarios that every runner has to pass: one for each reaction that an attempt can lead to,
  * of a job that calls a port and of one that doesn't, and one for each that giving a row up can.
  */
object WishingScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val librarian: Author = Author(member = Some(MemberId("librarian")))
  val id: UUID = UUID.fromString("00000000-0000-0000-0000-0000000000c1")
  val other: UUID = UUID.fromString("00000000-0000-0000-0000-0000000000c2")
  val wish: WishId = WishId("1")
  val noon: Instant = Instant.parse("2026-03-04T12:00:00Z")

  /** What each of the commands that deny a wish is supplied. */
  val denial = (id = id, now = noon)

  def wishing(wish: WishId, member: MemberId, book: String, due: Instant = noon, priority: Int = 1) =
    wished(Wished(wish, member, BookId(book), priority, due))

  def arrival(member: MemberId, book: String, wish: WishId, id: UUID = other) =
    ordered(Ordered(id, wish, member, BookId(book), number = 1))

  private val ordersAWish = scenario(orderBooks, _: String)
    .givenEvents(librarian)(joined(Joined(alice)), wishing(wish, alice, "1"))

  /** Attempts of the job that calls the supplier. */
  val orders: List[Scenario.Attempt] = List(
    ordersAWish("The book of a wish that is due is ordered from the supplier")
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("1"), 7)
      .thenIssued(BookId("1"), List(ordered(Ordered(id, wish, alice, BookId("1"), number = 7))), automaton),
    ordersAWish("A wish isn't due a microsecond before its time")
      .whenAttempted(wish, at = noon.minus(1, ChronoUnit.MICROS), (id = id))
      .thenIdle,
    scenario(orderBooks, "A wish is due within the microsecond of its time, as no store tells it apart")
      .givenEvents(librarian)(joined(Joined(alice)), wishing(wish, alice, "1", due = noon.plusNanos(999)))
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("1"), 7)
      .thenIssued(BookId("1"), List(ordered(Ordered(id, wish, alice, BookId("1"), number = 7))), automaton),
    scenario(orderBooks, "A wish that nobody made has no row to take")
      .givenEvents(librarian)(joined(Joined(alice)), wishing(WishId("2"), alice, "1"))
      .whenAttempted(wish, at = noon, (id = id))
      .thenIdle,
    ordersAWish("A wish whose book was ordered is off the list")
      .givenEvents(librarian)(arrival(alice, "1", wish))
      .whenAttempted(wish, at = noon, (id = id))
      .thenIdle,
    ordersAWish("The wish of a member who had three books ordered is skipped before the supplier is asked")
      .givenEvents(librarian)(
        arrival(alice, "2", WishId("2"), UUID(0, 2)),
        arrival(alice, "3", WishId("3"), UUID(0, 3)),
        arrival(alice, "4", WishId("4"), UUID(0, 4))
      )
      .whenAttempted(wish, at = noon, (id = id))
      .thenSkipped,
    ordersAWish("A book that is out of print is skipped once the supplier said so")
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("1"), 0)
      .thenSkipped(BookId("1")),
    ordersAWish("A supplier that the port table doesn't answer for fails the attempt")
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("2"), 7)
      .thenUnanswered(BookId("1")),
    ordersAWish("A book ordered for the same member by another wish is dropped")
      .givenEvents(librarian)(arrival(alice, "1", WishId("2")))
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("1"), 7)
      .thenDropped(BookId("1"), AlreadyOrdered),
    scenario(orderBooks, "The wish of somebody who never joined is a rejection that the job doesn't drop")
      .givenEvents(librarian)(wishing(wish, bob, "1"))
      .whenAttempted(wish, at = noon, (id = id))
      .answering(BookId("1"), 7)
      .thenUndropped(BookId("1"), NoMember(bob))
  )

  private val remindsAlice = scenario(remindMembers, _: String)
    .givenEvents(librarian)(joined(Joined(alice)), wishing(wish, alice, "1"))

  val nextWeek: Instant = Instant.parse("2026-03-11T12:00:00Z")

  /** Attempts of the job that calls no port. */
  val reminders: List[Scenario.Attempt] = List(
    remindsAlice("A member is reminded as themself, and again a week later")
      .whenAttempted(alice, at = noon, (now = noon))
      .thenIssued(List(reminded(Reminded(alice, nextWeek))), Author(Some(alice))),
    remindsAlice("A member who was reminded isn't due again before the week is over")
      .givenEvents(librarian)(reminded(Reminded(alice, nextWeek)))
      .whenAttempted(alice, at = noon, (now = noon))
      .thenIdle,
    scenario(remindMembers, "A wish from before the library opened is skipped")
      .givenEvents(librarian)(joined(Joined(alice)), wishing(wish, alice, "1", due = Instant.EPOCH))
      .whenAttempted(alice, at = noon, (now = noon))
      .thenSkipped,
    remindsAlice("A reminder whose next one would be past already is dropped")
      .whenAttempted(alice, at = noon, (now = nextWeek.plusSeconds(1)))
      .thenDropped(LongAgo),
    scenario(remindMembers, "Somebody who never joined isn't reminded, which the job doesn't drop")
      .givenEvents(librarian)(wishing(wish, bob, "1"))
      .whenAttempted(bob, at = noon, (now = noon))
      .thenUndropped(NoMember(bob))
  )

  /** What each job does once its last attempt failed. */
  val givingUp: List[Scenario.GivingUp] = List(
    ordersAWish("A wish is denied once its last attempt failed, without asking the supplier again")
      .whenGivenUp(wish, at = noon, denial)
      .thenIssued(List(denied(Denied(id, wish))), automaton),
    ordersAWish("A wish that isn't due any more isn't denied")
      .whenGivenUp(wish, at = noon.minusSeconds(1), denial)
      .thenIdle,
    ordersAWish("A wish whose book was ordered by another one is dropped instead of denied")
      .givenEvents(librarian)(arrival(alice, "1", WishId("2")))
      .whenGivenUp(wish, at = noon, denial)
      .thenDropped(AlreadyOrdered),
    scenario(orderBooks, "The wish of somebody who never joined can't be denied either, which the job doesn't drop")
      .givenEvents(librarian)(wishing(wish, bob, "1"))
      .whenGivenUp(wish, at = noon, denial)
      .thenUndropped(NoMember(bob)),
    remindsAlice("A member whose reminder failed is reminded four weeks later")
      .whenGivenUp(alice, at = noon, (now = noon))
      .thenIssued(List(reminded(Reminded(alice, Instant.parse("2026-04-01T12:00:00Z")))), Author(Some(alice)))
  )

  val attempts: List[Scenario.Attempt] = orders ++ reminders

  /** A scenario of a job whose request throws, which no outcome can expect: it is unreactable. */
  val unreactable: Scenario.Attempt = scenario(orderBroken, "A torn order form is unreactable")
    .givenEvents(librarian)(wishing(wish, alice, "1"))
    .whenAttempted(wish, at = noon, (id = id))
    .answering(BookId("1"), 7)
    .thenUnanswered(BookId("1"))

  /** Scenarios of a job whose commands throw, which is the command's failure, not the job's: it passes through the
    * runner as it does in a command scenario.
    */
  val snapped: Scenario.Attempt = scenario(denySnapped, "A denial whose command throws fails as the command does")
    .givenEvents(librarian)(wishing(wish, alice, "1"))
    .whenAttempted(wish, at = noon)
    .thenSkipped
