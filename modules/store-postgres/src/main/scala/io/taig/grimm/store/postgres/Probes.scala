package io.taig.grimm.store.postgres

import cats.effect.Async
import cats.syntax.all.*
import fs2.io.net.SocketOption
import jdk.net.ExtendedSocketOptions

import java.nio.channels.SocketChannel
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** How either end of a connection notices within half a minute that the other one is gone, if nothing tells it so, as
  * when a machine or the network between the two is. Otherwise, their systems would notice after hours: Postgres would
  * keep the locks of a node for as long (ADR 0066), and a node would wait for an answer.
  *
  * The systems ask each other, and neither Postgres nor Grimm does anything for it. Whichever of these timings a system
  * doesn't know, it goes without.
  */
private[postgres] object Probes:
  /** After how many seconds without a word either side asks the other whether it is still there. */
  val idle: Int = 15

  /** How many seconds later it asks again. */
  val interval: Int = 5

  /** How often it asks before it takes the connection for lost. */
  val count: Int = 3

  /** How many seconds all of that takes. A system asks nothing while the other side hasn't acknowledged yet what it was
    * sent, such as that something was appended. So Postgres also takes a connection for lost once that takes as long
    * (ADR 0067). Java has no such option, so a node only learns from its system that what it sent never arrived, which
    * takes a quarter of an hour on Linux (ADR 0070).
    */
  val limit: Int = idle + interval * count

  /** The parameters that a connection is opened with, for the end of Postgres. */
  val parameters: Map[String, String] = Map(
    "tcp_keepalives_count" -> count.toString,
    "tcp_keepalives_idle" -> idle.toString,
    "tcp_keepalives_interval" -> interval.toString,
    "tcp_user_timeout" -> (limit * 1000).toString
  )

  /** The options of a connection's socket, for the end of the node. */
  def options[F[_]](using F: Async[F]): F[List[SocketOption]] =
    F.blocking(Using.resource(SocketChannel.open())(_.supportedOptions.asScala.toSet))
      .map: supported =>
        val timings = List(
          ExtendedSocketOptions.TCP_KEEPIDLE -> idle,
          ExtendedSocketOptions.TCP_KEEPINTERVAL -> interval,
          ExtendedSocketOptions.TCP_KEEPCOUNT -> count
        )
        SocketOption.keepAlive(true) :: timings.collect:
          case (option, value) if supported.contains(option) => SocketOption.integer(option, value)
