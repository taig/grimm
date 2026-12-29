package io.taig.grimm.scenario

import io.taig.grimm.Contains
import io.taig.grimm.EventModel
import io.taig.grimm.Inline
import io.taig.grimm.ReadModel
import io.taig.grimm.global
import io.taig.grimm.projection
import io.taig.grimm.readModel

/** Eight inline read models that all fold a return, with rows of different keys, states and columns: some are kept by
  * the shelf, some globally, and some by the member, whom a return through the drop box doesn't name, so it folds into
  * no row of theirs. Beside them, the same event model with only one of them, and with none.
  */
object Returns:
  import io.taig.grimm.Fixture.{*, given}
  import io.taig.otter.component.JsonComponent.*
  import Visitors.Donors
  import Visitors.donors

  val author: Author = Author(member = None)

  /** How many books came back to each shelf. */
  val Shelved = projection("Shelved", by = Shelf)(0).on(returned)((count, _) => count + 1)

  /** How many books each member brought back. */
  val Brought = projection("Brought", by = Member)(0).on(returned)((count, _) => count + 1)

  /** How many books came back, anywhere. */
  val Returning = projection("Returning", global)(0).on(returned)((count, _) => count + 1)

  /** Who brought books back to each shelf. */
  val Bringing = projection("Bringing", by = Shelf)(Donors(Set.empty))
    .on(returned)((bringing, event) => Donors(bringing.members ++ event.data.member))

  /** Who brought books back, anywhere. */
  val Known = projection("Known", global)(Donors(Set.empty))
    .on(returned)((known, event) => Donors(known.members ++ event.data.member))

  /** Where the last book came back. */
  val Latest = projection("Latest", global)(Location(ShelfId("")))
    .on(returned)((_, event) => Location(event.data.shelf))

  /** Where the last book of each member came back. */
  val Seen = projection("Seen", by = Member)(Location(ShelfId("")))
    .on(returned)((_, event) => Location(event.data.shelf))

  val ShelfReturns = readModel(Shelved, int, version = 1, Inline)
  val MemberReturns = readModel(Brought, int, version = 1, Inline)
  val AllReturns = readModel(Returning, int, version = 1, Inline)
  object ShelfReturners extends ReadModel(Bringing, donors, version = 1, Inline):
    val broughtBy = lookup(state => Contains(state.members, memberId)).list
  val AllReturners = readModel(Known, donors, version = 1, Inline)
  val LastShelf = readModel(Latest, location, version = 1, Inline)
  val LastShelves = readModel(Seen, location, version = 1, Inline)

  /** A return to `shelf` by `member`, or through the drop box. */
  def bring(shelf: ShelfId, member: Option[MemberId]) = returned(Returned(BookId("1"), shelf, member))

  val none =
    EventModel("Returns")(events, constraints = EmptyTuple, commands = giveBack, readModels = EmptyTuple)

  val one =
    EventModel("Returns")(events, constraints = EmptyTuple, commands = giveBack, readModels = ShelfReturns)

  val eight = EventModel("Returns")(
    events,
    constraints = EmptyTuple,
    commands = giveBack,
    readModels = (
      ShelfReturns,
      MemberReturns,
      AllReturns,
      ShelfReturners,
      AllReturners,
      LastShelf,
      LastShelves,
      Visitors.Visited
    )
  )
