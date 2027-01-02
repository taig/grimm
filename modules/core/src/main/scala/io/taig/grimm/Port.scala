package io.taig.grimm

import io.taig.otter.Json

import java.time.Instant

/** A declared external system that an automation or a job calls: a permanent literal name `N`, the shape of its
  * requests `Q` and of its responses `R`. The application supplies what answers it, a [[Port.Handler]], when it runs
  * the store's runners.
  *
  * A failure the domain should record, such as a mail that bounced, belongs in `R`. Anything the handler raises fails
  * the event or the row, which the port is called for again later, until whatever calls it gives up, if it ever does.
  * Only a [[Port.NotNow]] fails nothing, and pauses whatever calls the port.
  */
final class Port[N <: String, Q, R] private[grimm] (val name: N, val request: Json[Q], val response: Json[R]):
  /** What answers this port in `F`: each request with its response. */
  type Handler[F[_]] = Q => F[R]

object Port:
  /** What a port's handler raises when the system it calls asks to be left alone, such as one whose limit is reached:
    * `until` a time that it names, or for a while. Nothing failed then. Whatever calls the port pauses, and calls it
    * for nothing until the pause is over (ADR 0069).
    */
  final case class NotNow(until: Option[Instant] = None)
      extends RuntimeException(s"The port asks to be left alone${until.fold("")(until => s" until $until")}")

  /** The name of a port. */
  type Name[X] <: String = X match
    case Port[n, ?, ?] => n

  /** The requests of a port. */
  type Request[X] = X match
    case Port[?, q, ?] => q

  /** The responses of a port. */
  type Response[X] = X match
    case Port[?, ?, r] => r
