package io.taig.grimm

/** An event as it sits in the global log, with the context that makes it interpretable.
  *
  * `Deposited(100)` says nothing on its own -- it means "account 1 received 100" only because of the stream it lives
  * in. Within a stream that context is implicit; across the whole log it has to be carried, which is why anything
  * reading globally reads `Committed` rather than bare events.
  *
  * @param position
  *   the log's length after this event was appended, so it doubles as the resume marker for whoever just read it.
  */
final case class Committed[+Event](position: Position, stream: StreamId, event: Event)
