package io.taig.grimm.store

import scala.concurrent.duration.FiniteDuration

/** A wait for a read model gave up `after` this long: its runner hadn't caught it up to the position waited for. Never
  * a failure of the write waited for, which stays appended.
  */
final case class Timeout(after: FiniteDuration)
