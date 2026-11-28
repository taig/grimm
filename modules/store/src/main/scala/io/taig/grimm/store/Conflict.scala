package io.taig.grimm.store

/** A command lost the race for its consistency boundary on every one of its `attempts`: other appends kept changing
  * what it decided on. Never a rejection, because the domain didn't refuse anything.
  */
final case class Conflict(attempts: Int)
