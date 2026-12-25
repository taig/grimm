package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.util.UUID

/** Examples of issuing vouchers. */
object VoucherScenarios:
  import ConferenceScenarios.{byGrace, created}
  import RegistrationScenarios.{ada, byAda, devconf, keynote, morning, otherconf, registration}

  val summer: RedemptionCode = RedemptionCode("SUMMER")
  val earlier: VoucherId = VoucherId(UUID.fromString("00000000-0000-0000-0000-0000000000b0"))
  val voucher: VoucherId = VoucherId(UUID.fromString("00000000-0000-0000-0000-0000000000b1"))

  val chaired: List[io.taig.grimm.Emitted[String]] =
    List(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))

  val commands: List[Scenario.Command] = List(
    scenario(issueVoucher, "The chair issues a voucher with a code")
      .givenEvents(chaired*)
      .when(IssueVoucher(devconf, summer), byAda, (voucher = voucher))
      .thenAccepted(List(voucherIssued(VoucherIssued(voucher, devconf, summer))), voucher),
    scenario(issueVoucher, "A code the conference issued before is rejected, naming the voucher that holds it")
      .givenEvents(chaired*)
      .givenEvents(voucherIssued(VoucherIssued(earlier, devconf, summer)))
      .when(IssueVoucher(devconf, summer), byAda, (voucher = voucher))
      .thenRejected(VoucherCodes)((summer, devconf), earlier),
    scenario(issueVoucher, "Another conference's voucher with the same code doesn't stand in the way")
      .givenEvents(chaired*)
      .givenEvents(voucherIssued(VoucherIssued(earlier, otherconf, summer)))
      .when(IssueVoucher(devconf, summer), byAda, (voucher = voucher))
      .thenAccepted(List(voucherIssued(VoucherIssued(voucher, devconf, summer))), voucher),
    scenario(issueVoucher, "Only the chair issues vouchers")
      .givenEvents(chaired*)
      .when(IssueVoucher(devconf, summer), byGrace, (voucher = voucher))
      .thenRejected(Chairing.NotChair)
  )

  /** DevConf published, with the keynote. */
  val open: List[io.taig.grimm.Emitted[String]] = List(
    conferencePublished(ConferencePublished(devconf)),
    sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
  )

  val redemptions: List[Scenario.Command] = List(
    scenario(registerForSession, "A registration redeems a voucher of the conference")
      .givenEvents(open*)
      .givenEvents(voucherIssued(VoucherIssued(voucher, devconf, summer)))
      .when(RegisterForSession(ada, keynote, devconf, Some(voucher)), byAda, (registration = registration))
      .thenAccepted(
        List(registered(Registered(registration, ada, keynote, devconf, morning, Some(voucher)))),
        registration
      ),
    scenario(registerForSession, "A voucher of another conference is invalid")
      .givenEvents(open*)
      .givenEvents(voucherIssued(VoucherIssued(voucher, otherconf, summer)))
      .when(RegisterForSession(ada, keynote, devconf, Some(voucher)), byAda, (registration = registration))
      .thenRejected(VoucherInvalid),
    scenario(registerForSession, "A voucher that was never issued is invalid")
      .givenEvents(open*)
      .when(RegisterForSession(ada, keynote, devconf, Some(voucher)), byAda, (registration = registration))
      .thenRejected(VoucherInvalid)
  )
