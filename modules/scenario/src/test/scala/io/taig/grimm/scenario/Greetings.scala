package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.otter.component.JsonComponent.*

/** A library that greets its members by the name they introduced themselves with, and erases a member who asks it to:
  * scenarios whose history holds an erasure event, which every runner reads the same.
  */
object Greetings:
  final case class MemberErased(member: MemberId)

  /** Erases the member: an erasure event of the member's values. */
  val memberErased = event("MemberErased")(field("member", memberId).toRecord.to[MemberErased])
    .tags(event => Member.of(event.member))
    .erases(Member)

  val Named = projection("Named", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, event) => Some(event.data.profile.name))

  /** Replies with the member's name, as a decision reads it. */
  val greet = command[MemberId]("Greet")
    .reads(member => (named = Named.of(member)))
    .decide((_, state, _, _) => Right(Accept(Nil, state.named)))
    .schemas(input = memberId, reply = personal(Member, string).nullable)

  val model = EventModel("Greetings")(Events(introduced, memberErased), commands = greet)

  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val librarian: Author = Author(member = None)

  def introducing(member: MemberId, name: String): io.taig.grimm.Emitted["Introduced"] =
    introduced(Introduced(member, Profile(Revealed(member, name), None)))

  val commands: List[Scenario.Command] = List(
    scenario(greet, "A member is greeted by the name they introduced themselves with")
      .givenEvents(introducing(alice, "Alice"), memberErased(MemberErased(bob)))
      .when(alice, librarian)
      .thenAccepted(Nil, Some(Revealed(alice, "Alice"))),
    scenario(greet, "A member's name reads shredded once an erasure event names them")
      .givenEvents(introducing(alice, "Alice"), memberErased(MemberErased(alice)))
      .when(alice, librarian)
      .thenAccepted(Nil, Some(Shredded(alice)))
  )
