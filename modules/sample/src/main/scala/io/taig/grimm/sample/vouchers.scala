package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*

// Vouchers: a conference's chair issues them, each with a code an attendee types in.

val Voucher = tagType("Voucher", VoucherId.schema)
val VoucherCode = tagType("VoucherCode", RedemptionCode.schema)

final case class VoucherIssued(voucher: VoucherId, conference: ConferenceId, code: RedemptionCode)

val voucherIssued = event("VoucherIssued")(
  (field("voucher", VoucherId.schema) :* field("conference", ConferenceId.schema) :* field(
    "code",
    RedemptionCode.schema
  ))
    .to[VoucherIssued]
).tags(event => (Voucher.of(event.voucher), Conference.of(event.conference), VoucherCode.of(event.code)))

/** A code is issued at most once per conference, ever: nothing releases it. Another conference may issue the same code.
  * The holder is the voucher, so a second voucher with the code is a second holder.
  */
val VoucherCodes = unique("VoucherCodes", value = (VoucherCode, Conference), holder = Voucher)
  .claimedBy(voucherIssued)(value = event => (event.code, event.conference), holder = _.voucher)
  .rejects("VoucherCodeTaken")

final case class IssueVoucher(conference: ConferenceId, code: RedemptionCode)

/** The chair issues a voucher with `code`. Replies with the voucher's id. */
val issueVoucher = command[IssueVoucher]("IssueVoucher")
  .reads(Organizing)(input => (conference = input.conference))
  .emits(voucherIssued)
  .rejects(Chairing.refusals)
  .supplies((voucher = fresh(VoucherId.schema)))
  .decide: (input, state, supplied, author) =>
    Chairing
      .check(state, author)
      .map: _ =>
        Accept(List(voucherIssued(VoucherIssued(supplied.voucher, input.conference, input.code))), supplied.voucher)
  .schemas(
    input = (field("conference", ConferenceId.schema) :* field("code", RedemptionCode.schema)).to[IssueVoucher],
    reply = VoucherId.schema
  )

/** The conference a voucher was issued for, once it is issued. */
val VoucherTerms = projection("VoucherTerms", by = Voucher)(Option.empty[ConferenceId])
  .on(voucherIssued)((_, event) => Some(event.data.conference))
