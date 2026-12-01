package io.taig.grimm.scenario

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Port

/** A reaction scenario's port table, read through the port its automation calls: each request it answers, written
  * through the port's request schema, with the response it answers it with. Requests and responses are erased, as an
  * automation's call holds them.
  */
final private class PortTable(write: Any => Json, rows: List[(Json, Any)]):
  /** `request`, one the automation built for the port, as JSON, and the response the table answers it with, if it
    * answers it: the response of the first row whose request is the same JSON.
    */
  def apply(request: Any): (Json, Option[Any]) =
    val asked = write(request)
    asked -> rows.collectFirst { case (json, response) if json == asked => response }

private object PortTable:
  /** The `answers` of a scenario, read through `port`: each request and response decoded by the port's schemas, and the
    * request written again, so that two spellings of the same request compare equal.
    */
  def apply(port: Port[?, ?, ?], answers: List[Answer]): Either[String, PortTable] = port match
    case port: Port[?, q, r] => typed[q, r](port, answers)

  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def typed[Q, R](port: Port[?, Q, R], answers: List[Answer]): Either[String, PortTable] =
    answers
      .traverse: answer =>
        for
          request <- Decode(port.request, answer.request, s"request to ${port.name}")
          response <- Decode(port.response, answer.response, s"response of ${port.name}")
        yield Encode(port.request, request) -> (response: Any)
      // The automation built the request through the port's declaration, so it is a `Q`
      .map(new PortTable(request => Encode(port.request, request.asInstanceOf[Q]), _))
