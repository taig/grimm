package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import scala.collection.immutable.SortedMap

/** Examples of a user's agenda. */
object AgendaScenarios:
  import RegistrationScenarios.*

  val reads: List[Scenario.Read] = List(
    scenario(MyAgenda, "A user's agenda holds the slot of every session they registered for")
      .givenEvents(byAda)(
        registered(Registered(earlier, ada, keynote, devconf, morning)),
        registered(Registered(registration, ada, workshop, devconf, lateMorning))
      )
      .thenFetched(ada, SortedMap(keynote -> morning, workshop -> lateMorning)),
    scenario(MyAgenda, "Another user's registration isn't on the agenda")
      .givenEvents(byAda)(
        registered(Registered(earlier, grace, keynote, devconf, morning)),
        registered(Registered(registration, ada, workshop, devconf, lateMorning))
      )
      .thenFetched(ada, SortedMap(workshop -> lateMorning)),
    scenario(MyAgenda, "A user who registered for nothing has an empty agenda")
      .givenEvents(byAda)(registered(Registered(earlier, grace, keynote, devconf, morning)))
      .thenFetched(ada, SortedMap.empty)
  )
