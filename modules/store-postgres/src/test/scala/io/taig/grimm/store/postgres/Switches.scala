package io.taig.grimm.store.postgres

import io.taig.grimm.Ascending
import io.taig.grimm.Descending
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.Path
import io.taig.grimm.ReadModel
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.projection
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** A read model whose lookups order by more columns than an index takes, and by one column more than once. */
object Switches:
  final case class Row(
      one: Boolean,
      two: Boolean,
      three: Boolean,
      four: Boolean,
      five: Boolean,
      six: Boolean,
      seven: Boolean,
      eight: Boolean
  )

  final case class Board(id: String, first: Row, second: Row, third: Row, fourth: Row, last: Boolean)

  given Metadata[String] = metadata(string)

  val row: Json.Record[Row] =
    (field("one", boolean) :*
      field("two", boolean) :*
      field("three", boolean) :*
      field("four", boolean) :*
      field("five", boolean) :*
      field("six", boolean) :*
      field("seven", boolean) :*
      field("eight", boolean)).to[Row]

  val board: Json.Record[Board] =
    (field("id", string) :*
      field("first", row) :*
      field("second", row) :*
      field("third", row) :*
      field("fourth", row) :*
      field("last", boolean)).to[Board]

  val BoardId = tagType("Board", string)

  val switched = event("Switched")(board).tags(event => BoardId.of(event.id))

  private val off: Row = Row(false, false, false, false, false, false, false, false)

  /** The board `id` with every switch off but the `last` one. */
  def at(id: String, last: Boolean): Board = Board(id, off, off, off, off, last)

  /** An ordering per switch of `row`. */
  private def ascending(row: Path[Board, Row]) = (
    Ascending(row.one, boolean),
    Ascending(row.two, boolean),
    Ascending(row.three, boolean),
    Ascending(row.four, boolean),
    Ascending(row.five, boolean),
    Ascending(row.six, boolean),
    Ascending(row.seven, boolean),
    Ascending(row.eight, boolean)
  )

  val Switching = projection("Switching", by = BoardId)(at("", last = false)).on(switched)((_, event) => event.data)

  object Switched extends ReadModel(Switching, board, version = 1, Inline):
    val sorted =
      lookup: board =>
        // The compiler only appends to a tuple that has a name
        val (first, second) = (ascending(board.first), ascending(board.second))
        val (third, fourth) = (ascending(board.third), ascending(board.fourth))
        first ++ second ++ third ++ fourth ++ Tuple1(Descending(board.last, boolean))
      .list
    val repeated = lookup(board =>
      (
        Equal(board.first.one, boolean),
        Ascending(board.first.one, boolean),
        Descending(board.first.two, boolean),
        Ascending(board.first.two, boolean)
      )
    ).list

  val model = EventModel("Switches")(
    Events(switched),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = Switched
  )
