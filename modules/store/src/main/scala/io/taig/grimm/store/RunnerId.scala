package io.taig.grimm.store

/** Which of a store's runners a signal or the status speaks of, and whose checkpoint a registration holds. */
enum RunnerId:
  /** The read model version `id`, inline ones included, though only an async one has a runner (ADR 0031). */
  case ReadModel(id: io.taig.grimm.ReadModel.Id)

  /** The erasure runner for the erasure event types whose [[Fingerprint.erasure]] is `types`: declaring other types
    * makes another erasure runner, which starts from the start (ADR 0031).
    */
  case Erasure(types: Fingerprint)

  /** The runner of the automation named `name`. */
  case Automation(name: String)
