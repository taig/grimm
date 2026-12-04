package io.taig.grimm.scenario

import cats.syntax.all.*
import io.circe.Json
import io.taig.grimm.Port

/** A reaction scenario's port table, read through the port its automation calls: each request it answers, written
  * through the port's request schema, with the response it answers it with. Requests and responses are erased, as an
  * automation's call holds them.
  */
final private class PortTable(write: Any => Json, rows: List[(Json, Any)]):
  /** The response the table answers `request`, one the automation built for the port, with: that of the first row whose
    * request is the same JSON. Raises [[PortTable.Unmatched]] if no row is, as a port's failing handler raises.
    */
  def answer(request: Any): Either[Throwable, Any] =
    val asked = write(request)
    rows.collectFirst { case (json, response) if json == asked => response }.toRight(PortTable.Unmatched(asked))

private object PortTable:
  /** What a port table raises for the request `request`, which it doesn't answer. */
  final class Unmatched(request: Json) extends RuntimeException(s"The port table doesn't answer ${request.noSpaces}")

  /** The `answers` of a scenario, read through `port`: each request and response decoded by the port's schemas, and the
    * request written again, so that two spellings of the same request compare equal.
    */
  def apply(port: Port[?, ?, ?], answers: List[Answer]): Either[String, PortTable] = port match
    case port: Port[?, q, r] => typed[q, r](port, answers)

  private def typed[Q, R](port: Port[?, Q, R], answers: List[Answer]): Either[String, PortTable] =
    answers
      .traverse: answer =>
        for
          request <- Decode(port.request, answer.request, s"request to ${port.name}")
          response <- Decode(port.response, answer.response, s"response of ${port.name}")
        yield Encode(port.request, request) -> (response: Any)
      .map(new PortTable(Encode.request(port), _))
