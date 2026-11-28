package io.taig.grimm

/** What a constraint's rejection carries: the value an append would leave with too many holders, and the holder that
  * already held it.
  */
final case class Held[+V, +H](value: V, holder: H)
