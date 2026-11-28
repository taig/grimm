package io.taig.grimm.scenario

import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.BookId
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Lockers.*

/** The fixture's constraints, with scenarios that every runner has to pass: a release by holder makes the guard and the
  * holder read follow the holders they find, a read in two rounds on a store.
  */
object LockerScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val carol: MemberId = MemberId("carol")
  val blue: LockerId = LockerId("blue")
  val front: ShelfId = ShelfId("front")
  val librarian: Author = Author(member = Some(MemberId("librarian")))

  val commands: List[Scenario.Command] = List(
    scenario(take, "A member takes a free locker")
      .when(Take(blue, bob), librarian)
      .thenAccepted(List(lockerTaken(LockerTaken(blue, bob)))),
    scenario(take, "A locker another member holds rejects the claim, naming that member")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)))
      .when(Take(blue, bob), librarian)
      .thenRejected(Occupancy)(blue, alice),
    scenario(take, "A member leaving frees the lockers they hold")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(alice)))
      .when(Take(blue, bob), librarian)
      .thenAccepted(List(lockerTaken(LockerTaken(blue, bob)))),
    scenario(take, "Another member leaving frees nothing of the holder's")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(carol)))
      .when(Take(blue, bob), librarian)
      .thenRejected(Occupancy)(blue, alice),
    scenario(claim, "The holder read finds no holder once the holder left, so the member claims the locker")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)), memberLeft(MemberLeft(alice)))
      .when(Take(blue, bob), librarian)
      .thenAccepted(List(lockerTaken(LockerTaken(blue, bob))), bob),
    scenario(claim, "The holder read finds the member holding the locker, and claims nothing")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)), lockerTaken(LockerTaken(LockerId("red"), bob)))
      .when(Take(blue, bob), librarian)
      .thenAccepted(Nil, alice),
    scenario(swap, "A handover that claims the locker before freeing it leaves only the new holder")
      .givenEvents(lockerTaken(LockerTaken(blue, alice)))
      .when(Swap(blue, alice, bob, freeFirst = false), librarian)
      .thenAccepted(List(lockerTaken(LockerTaken(blue, bob)), lockerFreed(LockerFreed(blue, alice)))),
    scenario(label, "A label names one book per shelf")
      .givenEvents(bookLabelled(BookLabelled(BookId("1"), front, LabelText("A1"))))
      .when(BookLabelled(BookId("2"), front, LabelText("A1")), librarian)
      .thenRejected(Labels)((LabelText("A1"), front), BookId("1"))
  )
