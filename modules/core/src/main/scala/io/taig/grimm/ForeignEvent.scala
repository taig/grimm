package io.taig.grimm

/** An event was emitted through another event type than the one the event set holds under the name `eventType`, so it
  * may have other data and other tags than everything that reads it expects (ADR 0043). A defect of the declaration,
  * never a rejection: nothing was appended.
  */
final case class ForeignEvent(eventType: String)
    extends RuntimeException(
      s"An event was emitted through another event type named $eventType than the event set's: declare it once and " +
        "refer to that one"
    )
