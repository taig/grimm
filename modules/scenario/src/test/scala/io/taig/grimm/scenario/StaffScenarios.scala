package io.taig.grimm.scenario

import io.taig.grimm.Fixture.Author
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.ShelfId
import io.taig.grimm.Staff.*

/** The fixture's at-least-one constraints, with scenarios that every runner has to pass: a release by holder finds the
  * holder's values through its claims, then their holders, a read in three rounds on a store.
  */
object StaffScenarios:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val carol: MemberId = MemberId("carol")
  val front: ShelfId = ShelfId("front")
  val director: Author = Author(member = Some(MemberId("director")))

  val commands: List[Scenario.Command] = List(
    scenario(dismiss, "The last librarian can't be dismissed")
      .givenEvents(librarianHired(LibrarianHired(alice)))
      .when(LibrarianDismissed(alice), director)
      .thenRejected(Librarians)(alice),
    scenario(dismiss, "A librarian is dismissed while another remains")
      .givenEvents(librarianHired(LibrarianHired(alice)), librarianHired(LibrarianHired(bob)))
      .when(LibrarianDismissed(alice), director)
      .thenAccepted(List(librarianDismissed(LibrarianDismissed(alice)))),
    scenario(resign, "The last curator of a shelf can't resign")
      .givenEvents(curatorAssigned(CuratorAssigned(front, alice)), librarianHired(LibrarianHired(bob)))
      .when(MemberResigned(alice), director)
      .thenRejected(Curators)(front, alice),
    scenario(resign, "A member who holds nothing resigns, releasing nothing")
      .givenEvents(curatorAssigned(CuratorAssigned(front, alice)), librarianHired(LibrarianHired(alice)))
      .when(MemberResigned(carol), director)
      .thenAccepted(List(memberResigned(MemberResigned(carol)))),
    scenario(resign, "A curator resigns while another curates the shelf")
      .givenEvents(curatorAssigned(CuratorAssigned(front, alice)), curatorAssigned(CuratorAssigned(front, bob)))
      .when(MemberResigned(alice), director)
      .thenAccepted(List(memberResigned(MemberResigned(alice))))
  )
