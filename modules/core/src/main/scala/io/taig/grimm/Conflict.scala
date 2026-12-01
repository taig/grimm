package io.taig.grimm

/** A command lost the race for its consistency boundary on every one of its `attempts`: other appends kept changing
  * what it decided on. Never a rejection, because the domain didn't refuse anything.
  *
  * The companion is what an automation lists to drop a conflict like a rejection: `.drops(AbstractChanged, Conflict)`.
  */
final case class Conflict(attempts: Int)
