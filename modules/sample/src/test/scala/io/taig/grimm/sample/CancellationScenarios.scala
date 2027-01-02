package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.time.Instant
import scala.collection.immutable.SortedMap

/** Examples of cancelling a session, which ends every registration in it, and of telling everyone who held one. */
object CancellationScenarios:
  import AgendaScenarios.adaSignedUp
  import ConferenceScenarios.byGrace
  import RegistrationScenarios.*
  import SessionScenarios.organized

  /** DevConf, chaired by ada and published, with the keynote that ada and grace registered for. */
  val booked: List[io.taig.grimm.Emitted[String]] = organized ++ List(
    conferencePublished(ConferencePublished(devconf)),
    sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
    registered(Registered(registration, ada, keynote, devconf, morning)),
    registered(Registered(earlier, grace, keynote, devconf, morning))
  )

  val cancel: CancelSession = CancelSession(keynote)

  /** When the chair cancels the keynote: the day before. */
  val dayBefore: Instant = Instant.parse("2026-05-03T12:00:00Z")

  val cancelled: SessionCancelled = SessionCancelled(keynote, devconf, dayBefore)

  val commands: List[Scenario.Command] = List(
    scenario(cancelSession, "The chair cancels a session, which ends every registration in it in the same append")
      .givenEvents(booked*)
      .when(cancel, byAda, (now = dayBefore))
      .thenAccepted(
        List(
          sessionCancelled(cancelled),
          registrationEnded(RegistrationEnded(registration, ada, keynote)),
          registrationEnded(RegistrationEnded(earlier, grace, keynote))
        )
      ),
    scenario(cancelSession, "A registration that ended before isn't ended again")
      .givenEvents(booked*)
      .givenEvents(registrationEnded(RegistrationEnded(earlier, grace, keynote)))
      .when(cancel, byAda, (now = dayBefore))
      .thenAccepted(
        List(
          sessionCancelled(cancelled),
          registrationEnded(RegistrationEnded(registration, ada, keynote))
        )
      ),
    scenario(cancelSession, "Only the chair cancels a session")
      .givenEvents(booked*)
      .when(cancel, byGrace, (now = dayBefore))
      .thenRejected(Chairing.NotChair),
    scenario(cancelSession, "A session cancelled already can't be cancelled again")
      .givenEvents(booked*)
      .givenEvents(sessionCancelled(cancelled))
      .when(cancel, byAda, (now = dayBefore))
      .thenRejected(SessionNotFound),
    scenario(cancelSession, "A session that was never scheduled can't be cancelled")
      .givenEvents(booked*)
      .when(CancelSession(workshop), byAda, (now = dayBefore))
      .thenRejected(SessionNotFound),
    scenario(registerForSession, "A cancelled session takes no registrations")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
        sessionCancelled(cancelled)
      )
      .when(register, byAda, (registration = registration))
      .thenRejected(SessionNotFound),
    scenario(registerForSession, "A registration that ended frees the user's time for another session")
      .givenEvents(
        conferencePublished(ConferencePublished(devconf)),
        sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10)),
        sessionScheduled(SessionScheduled(workshop, devconf, lateMorning, capacity = 10)),
        registered(Registered(earlier, ada, keynote, devconf, morning)),
        registrationEnded(RegistrationEnded(earlier, ada, keynote))
      )
      .when(RegisterForSession(ada, workshop, devconf), byAda, (registration = registration))
      .thenAccepted(List(registered(Registered(registration, ada, workshop, devconf, lateMorning))), registration)
  )

  /** What ada is told once the keynote she registered for is cancelled. */
  val apology: Mail =
    Mail("ada@example.com", "DevConf: a session is cancelled", "It would have started at 2026-05-04T09:00:00Z")

  val adaEnded: RegistrationEnded = RegistrationEnded(registration, ada, keynote)

  val reactions: List[Scenario.Reaction] = List(
    scenario(announceCancellation, "Whoever held a seat in a cancelled session is told, by the conference's title")
      .givenEvents(userSignedUp(adaSignedUp))
      .givenEvents(booked*)
      .givenEvents(sessionCancelled(cancelled))
      .when(registrationEnded(adaEnded), byAda)
      .answering(apology, ())
      .thenCalled(apology),
    scenario(announceCancellation, "A user erased before the mail goes out isn't told, as their address is shredded")
      .givenEvents(userSignedUp(adaSignedUp))
      .givenEvents(booked*)
      .givenEvents(sessionCancelled(cancelled), userErased(UserErased(ada)))
      .when(registrationEnded(adaEnded), byAda)
      .thenSkipped,
    scenario(
      announceCancellation,
      "A session that was never scheduled names no conference, so there is nothing to tell"
    )
      .givenEvents(userSignedUp(adaSignedUp))
      .givenEvents(booked*)
      .when(registrationEnded(RegistrationEnded(registration, ada, workshop)), byAda)
      .thenSkipped
  )

  val reads: List[Scenario.Read] = List(
    scenario(MyAgenda, "A cancelled session leaves the agenda of everyone registered for it")
      .givenEvents(byAda)(
        userSignedUp(adaSignedUp),
        registered(Registered(registration, ada, keynote, devconf, morning)),
        sessionCancelled(cancelled),
        registrationEnded(RegistrationEnded(registration, ada, keynote))
      )
      .thenFetched(ada, AgendaPage(Some(adaSignedUp.name), SortedMap.empty))
  )
