package io.taig.grimm.store

import java.util.UUID

/** The node `node` began to try something for the runner `runner` and never said how that ended, so its process died
  * meanwhile, or it lost the store. Whoever runs the runner next counts that as a failure of what was tried, as that
  * may well be what brought the process down (ADR 0070).
  */
final case class Crashed(runner: RunnerId.Attempting, node: UUID)
    extends RuntimeException(s"The node $node never finished what it tried for the runner $runner")
