package io.taig.grimm.store

/** The handler of the port named `port` raised `cause` when it was called for what was `tried`. Whoever tried it calls
  * the port for it again after a pause, unless it gives it up. Its entry holds the class of `cause`, never its message.
  * A failure the domain should record belongs in the port's response instead.
  */
final case class Unanswered(tried: Tried, port: String)(val cause: Throwable)
    extends RuntimeException(s"The port $port didn't answer ${tried.by} for ${tried.what}", cause)
