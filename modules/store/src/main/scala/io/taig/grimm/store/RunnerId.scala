package io.taig.grimm.store

/** Which of a store's runners a signal or the status speaks of, and whose checkpoint a registration holds. */
enum RunnerId:
  /** The read model version `id`, inline ones included, though only an async one has a runner (ADR 0031). */
  case ReadModel(id: io.taig.grimm.ReadModel.Id)

  /** The erasure runner whose [[Fingerprint.erasure]] of what it erases, each erasure event type with the tag types of
    * the subjects it erases, is `erasing`: declaring it to erase anything else makes another erasure runner, which
    * starts from the start (ADR 0031).
    */
  case Erasure(erasing: Fingerprint)

  /** The runner of the automation named `name`. */
  case Automation(name: String)

  /** The runner of the job named `name`, which has no checkpoint: its registration's never leaves the start. */
  case Job(name: String)

object RunnerId:
  /** The runners that attempt one thing after the other, and so have a concurrency window, and a port that may ask to
    * be left alone.
    */
  type Attempting = RunnerId.Automation | RunnerId.Job
