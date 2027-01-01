package io.taig.grimm

import io.taig.otter.Json

/** A declared external system that an automation or a job calls: a permanent literal name `N`, the shape of its
  * requests `Q` and of its responses `R`. The application supplies what answers it, a [[Port.Handler]], when it runs
  * the store's runners.
  *
  * A failure the domain should record, such as a mail that bounced, belongs in `R`. Anything the handler raises fails
  * the event or the row, which the port is called for again later, until whatever calls it gives up, if it ever does.
  */
final class Port[N <: String, Q, R] private[grimm] (val name: N, val request: Json[Q], val response: Json[R]):
  /** What answers this port in `F`: each request with its response. */
  type Handler[F[_]] = Q => F[R]

object Port:
  /** The name of a port. */
  type Name[X] <: String = X match
    case Port[n, ?, ?] => n

  /** The requests of a port. */
  type Request[X] = X match
    case Port[?, q, ?] => q

  /** The responses of a port. */
  type Response[X] = X match
    case Port[?, ?, r] => r
