package io.taig.grimm.scenario.ziotest

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm.EventModel
import io.taig.grimm.scenario.Outcome
import io.taig.grimm.scenario.Result
import zio.test.*

object ScenariosTest extends ZIOSpecDefault:
  val accepted: Outcome = Outcome.Accepted(
    List(
      Outcome.Event(
        "Borrowed",
        Json.obj("book" -> Json.fromString("1")),
        List("Shelf:front"),
        Json.obj("member" -> Json.Null)
      )
    ),
    reply = Json.fromString("loan")
  )

  val rejected: Outcome = Outcome.Rejected("ShelfFull", data = None)

  override def spec: Spec[TestEnvironment, Any] = suite("ScenariosTest")(
    test("a passed scenario is a successful assertion"):
      assertTrue(Scenarios.assertion(Result.Passed).isSuccess)
    ,
    test("a failed or invalid scenario is a failed assertion"):
      assertTrue(
        Scenarios.assertion(Result.Failed(accepted, rejected)).isFailure,
        Scenarios.assertion(Result.Invalid("Unknown event type Burned")).isFailure,
        Scenarios
          .assertion(
            Result.InvalidModel(NonEmptyList.of(EventModel.Violation.UnknownEventType("command:Move", "BookMoved")))
          )
          .isFailure
      )
    ,
    test("a failure prints the expected and the actual outcome as JSON"):
      assertTrue(
        Scenarios.report(accepted, rejected) ==
          """expected:
            |{
            |  "accepted" : {
            |    "events" : [
            |      {
            |        "type" : "Borrowed",
            |        "data" : {
            |          "book" : "1"
            |        },
            |        "tags" : [
            |          "Shelf:front"
            |        ],
            |        "metadata" : {
            |          "member" : null
            |        }
            |      }
            |    ],
            |    "reply" : "loan"
            |  }
            |}
            |actual:
            |{
            |  "rejected" : {
            |    "rejection" : "ShelfFull",
            |    "data" : null
            |  }
            |}""".stripMargin
      )
  )
