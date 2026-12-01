package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

import scala.collection.immutable.SortedMap

// My agenda: what a user sees of their own registrations. In a file of its own, because it reads both the users and the
// registrations, which each declare what the other needs.

/** A user's agenda as the user sees it: their name, once they signed up, and the slot of each session they hold a seat
  * in. Erasing the user shreds the name, and the sessions stay.
  */
final case class AgendaPage(name: Option[Personal[UserId, String]], sessions: SortedMap[SessionId, TimeSlot])

val AgendaPages = projection("AgendaPages", by = User)(AgendaPage(name = None, sessions = SortedMap.empty))
  .on(userSignedUp)((page, event) => page.copy(name = Some(event.data.name)))
  .on(registered)((page, event) => page.copy(sessions = page.sessions.updated(event.data.session, event.data.slot)))
  .on(registrationEnded)((page, event) => page.copy(sessions = page.sessions - event.data.session))

/** A user's agenda as a read model stores it: the name, and each session's slot under the session's id. */
val agendaPage: Json.Record[AgendaPage] =
  (field("name", personal(User, string)).nullable :*
    field("sessions", dictionary.map(SessionId.schema, timeSlot))).to[AgendaPage]

/** A user's agenda, fetched by the user. Inline, so it holds a registration as soon as the command returns. Version 2
  * drops the sessions whose registration ended.
  */
val MyAgenda = readModel(AgendaPages, agendaPage, version = 2, Inline)
