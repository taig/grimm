package io.taig.grimm

import io.taig.otter.Json

/** The metadata of one bounded context: facts recorded with every event beside its data, such as its author.
  *
  * Declared once, as a given, so every projection, decision model and command of the bounded context is typed by the
  * same `M` without naming it: `given Metadata[Author] = metadata(authorSchema)`.
  */
final class Metadata[M] private[grimm] (val schema: Json[M])
