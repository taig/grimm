package io.taig.grimm.scenario

import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.projection
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** Meters whose readings are printed by what tells the forms of a number apart: scenarios that every runner decides and
  * judges alike, whatever form their numbers are written in.
  */
object Meters:
  final case class Reading(meter: String, change: Double, total: BigDecimal)

  val Meter = tagType("Meter", string)

  val reading: Json.Record[Reading] =
    (field("meter", string) :* field("change", double) :* field("total", bigDecimal)).to[Reading]

  val taken = event("ReadingTaken")(reading).tags(event => Meter.of(event.meter))

  /** Tells zero from negative zero, and the total by its scale. */
  val Printed = projection("Printed", by = Meter)("")
    .on(taken)((_, event) => s"${1 / event.data.change} ${event.data.total}")

  val take = command[Reading]("TakeReading")
    .emits(taken)
    .decide((input, _, _, _) => Right(Accept(List(taken(input)), ())))
    .schemas(input = reading)

  val print = command[String]("Print")
    .reads(meter => (printed = Printed.of(meter)))
    .decide((_, state, _, _) => Right(Accept(Nil, state.printed)))
    .schemas(input = string, reply = string)

  val model = EventModel("Meters")(Events(taken), commands = (take, print))

  val librarian: Author = Author(member = None)

  /** A reading whose numbers a store writes in another form. */
  val unusual: Reading = Reading("attic", -0.0, BigDecimal("1E+2"))

  val commands: List[Scenario.Command] = List(
    scenario(take, "A reading is expected as it was taken")
      .when(unusual, librarian)
      .thenAccepted(List(taken(unusual))),
    scenario(print, "A reading is decided on as a store gives it back")
      .givenEvents(taken(unusual))
      .when("attic", librarian)
      .thenAccepted(Nil, "Infinity 100")
  )
