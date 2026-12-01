package io.taig.grimm.store

/** Which of a store's runners a signal or the status speaks of. */
enum RunnerId:
  /** The runner of the async read model version `id`. */
  case ReadModel(id: io.taig.grimm.ReadModel.Id)

  /** The erasure runner for the erasure event types whose [[Fingerprint.erasure]] is `types`: declaring other types
    * makes another erasure runner, which starts from the start (ADR 0031).
    */
  case Erasure(types: Fingerprint)

  /** The runner of the automation named `name`. */
  case Automation(name: String)
