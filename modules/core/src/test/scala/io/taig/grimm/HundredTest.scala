package io.taig.grimm

import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Fixture.Rare
import io.taig.grimm.Fixture.given
import io.taig.grimm.Hundred.*
import zio.test.*

import scala.compiletime.testing.Error
import scala.compiletime.testing.typeCheckErrors

/** What [[Hundred]] declares, and what of it is refused. Its declarations hold that there may be so many by compiling
  * at all.
  */
object HundredTest extends ZIOSpecDefault:
  val names: List[String] = List.range(1, 101).map(_.toString)

  def messages(errors: List[Error]): String = errors.map(_.message).mkString("\n")

  override val spec: Spec[TestEnvironment, Any] = suite("HundredTest")(
    test("event types, also when sets are combined"):
      val combined = events ++ Events(other)
      assertTrue(events.types.map(_.name) == names, combined.types.map(_.name) == names :+ "Other")
    ,
    test("commands, constraints, read models, automations and jobs"):
      assertTrue(
        model.constraints.map(_.name) == names,
        model.commands.map(_.name) == names,
        model.readModels.map(_.name) == names,
        model.automations.map(_.name) == names,
        model.jobs.map(_.name) == List.range(101, 201).map(_.toString)
      )
    ,
    test("reads of a decision model, a command and an automation, also in a further step"):
      val inModel = decisionModel("Hundred", NamedTuple.Empty).reads(_ => reads).thenReads(_ => (other = Total))
      val inCommand = command[MemberId]("Hundred")
        .reads(_ => reads)
        .thenReads(_ => (other = Total))
        .decide((_, state, _, _) => Right(Accept(Nil, state.other)))
      val inAutomation = automation("Hundred")
        .triggeredBy(other)
        .reads(_ => reads)
        .thenReads(_ => (other = Total))
        .calls(Bell)((event, _) => Some(event.data))
      assertTrue(
        inModel.reads.map(_._1) == names,
        inModel.furtherSteps.map(_.map(_._1)) == List(List("other")),
        inCommand.model.map(_.model.reads.map(_._1)).contains(names),
        inAutomation.model.map(_.model.reads.map(_._1)).contains(names)
      )
    ,
    test("event types that trigger an automation narrowed by a bare tag type"):
      val narrowed = automation("Narrowed").triggeredBy(eventTypes, Rare).calls(Bell)((event, _) => Some(event.data))
      assertTrue(narrowed.triggers.map(_.name) == names)
    ,
    test("two of the same name are refused, however many there are"):
      val twoEventTypes = typeCheckErrors("""Events(eventTypes ++ (other, other))""")
      val twoCombined = typeCheckErrors("""events ++ Events(event("50")(Fixture.memberId))""")
      val twoCommands = typeCheckErrors("""EventModel("Hundred")(events, commands ++ commands.take(1))""")
      val twoConstraints =
        typeCheckErrors("""EventModel("Hundred")(events, constraints ++ constraints.take(1), commands)""")
      val twoReadModels =
        typeCheckErrors("""EventModel("Hundred")(events, constraints, commands, readModels ++ readModels.take(1))""")
      val twoAutomations = typeCheckErrors(
        """EventModel("Hundred")(events, constraints, commands, readModels, automations ++ automations.take(1))"""
      )
      val twoJobs = typeCheckErrors(
        """EventModel("Hundred")(events, constraints, commands, readModels, automations, jobs ++ jobs.take(1))"""
      )
      val twoReads = typeCheckErrors(
        """command[MemberId]("Hundred").reads(_ => reads).thenReads(_ => NamedTuple.build[Tuple1["50"]]()(Tuple1(Total)))"""
      )
      assertTrue(
        messages(twoEventTypes) == "Two event types are named Other",
        messages(twoCombined) == "Two event types are named 50",
        messages(twoCommands) == "Two commands are named 1",
        messages(twoConstraints) == "Two constraints are named 1",
        messages(twoReadModels) == "Two read models are named 1",
        messages(twoAutomations) == "Two automations are named 1",
        messages(twoJobs) == "Two jobs are named 101",
        messages(twoReads) == "Two reads are named 50"
      )
  )
