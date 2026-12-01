package io.taig.grimm.sample

import io.taig.grimm.*

val events = Events(
  userSignedUp,
  administratorGranted,
  administratorRevoked,
  userErased,
  conferenceCreated,
  conferenceRenamed,
  conferencePublished,
  conferenceLocated,
  chairAppointed,
  chairHandedOver,
  voucherIssued,
  sessionScheduled,
  speakerErased,
  registered
)

/** The bounded context: everything that a store or a runner interprets, reached from one value. */
val conferenceModel = EventModel("Conference")(
  events,
  constraints = (UserIdentity, LastAdministrator, ConferenceSlug, Chair, VoucherCodes),
  commands = (
    signIn,
    grantAdministrator,
    revokeAdministrator,
    eraseUser,
    createConference,
    renameConference,
    handOverChair,
    issueVoucher,
    scheduleSession,
    eraseSpeaker,
    registerForSession
  ),
  readModels = (MyAgenda, ConferenceDirectory, PublicSchedule)
)
