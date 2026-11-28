package io.taig.grimm.sample

import io.taig.grimm.*

val events = Events(
  userSignedUp,
  conferenceCreated,
  conferenceRenamed,
  conferencePublished,
  chairAppointed,
  chairHandedOver,
  voucherIssued,
  sessionScheduled,
  registered
)

/** The bounded context: everything that a store or a runner interprets, reached from one value. */
val conferenceModel = EventModel("Conference")(
  events,
  constraints = (UserIdentity, ConferenceSlug, Chair, VoucherCodes),
  commands = (signIn, createConference, renameConference, handOverChair, issueVoucher, registerForSession)
)
