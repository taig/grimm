package io.taig.grimm.sample

import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import scala.collection.immutable.SortedMap

/** Examples of a user's agenda. */
object AgendaScenarios:
  import RegistrationScenarios.*

  /** Ada, signed up with her name and email address. */
  val adaSignedUp: UserSignedUp =
    UserSignedUp(ada, UserScenarios.adaAtGoogle, Revealed(ada, "Ada Lovelace"), Revealed(ada, "ada@example.com"))

  val reads: List[Scenario.Read] = List(
    scenario(MyAgenda, "A user's agenda holds the slot of every session they registered for")
      .givenEvents(byAda)(
        registered(Registered(earlier, ada, keynote, devconf, morning)),
        registered(Registered(registration, ada, workshop, devconf, lateMorning))
      )
      .thenFetched(ada, AgendaPage(name = None, SortedMap(keynote -> morning, workshop -> lateMorning))),
    scenario(MyAgenda, "Another user's registration isn't on the agenda")
      .givenEvents(byAda)(
        registered(Registered(earlier, grace, keynote, devconf, morning)),
        registered(Registered(registration, ada, workshop, devconf, lateMorning))
      )
      .thenFetched(ada, AgendaPage(name = None, SortedMap(workshop -> lateMorning))),
    scenario(MyAgenda, "A user who registered for nothing has an empty agenda")
      .givenEvents(byAda)(registered(Registered(earlier, grace, keynote, devconf, morning)))
      .thenFetched(ada, AgendaPage(name = None, SortedMap.empty)),
    scenario(MyAgenda, "A user's agenda shows the name they signed up with")
      .givenEvents(byAda)(userSignedUp(adaSignedUp), registered(Registered(earlier, ada, keynote, devconf, morning)))
      .thenFetched(ada, AgendaPage(Some(Revealed(ada, "Ada Lovelace")), SortedMap(keynote -> morning))),
    scenario(MyAgenda, "Erasing a user shreds their name on their agenda, and their sessions stay")
      .givenEvents(byAda)(
        userSignedUp(adaSignedUp),
        registered(Registered(earlier, ada, keynote, devconf, morning)),
        userErased(UserErased(ada))
      )
      .thenFetched(ada, AgendaPage(Some(Shredded(ada)), SortedMap(keynote -> morning)))
  )
