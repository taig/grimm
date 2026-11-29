package io.taig.grimm.store

import cats.Applicative
import io.taig.grimm.ReadModel

/** A typed report of something that happened while the store started, served or ran, handed to the `Signal => F[Unit]`
  * the application supplies (ADR 0009). It carries identifiers only, never event data or state.
  */
sealed trait Signal

object Signal:
  /** The handler that does nothing with a signal: the default wherever an application can supply one. */
  def ignore[F[_]](using F: Applicative[F]): Signal => F[Unit] = _ => F.unit

  /** What acquiring a store reports. */
  enum Startup extends Signal:
    /** The version `readModel` wasn't current, and is now built from the event store and current. */
    case Built(readModel: ReadModel.Id)

    /** The version `readModel` is stored, but the event model declares no read model of its name. It is kept as it is:
      * Grimm never drops what it can't tell was given up for good.
      */
    case Undeclared(readModel: ReadModel.Id)
