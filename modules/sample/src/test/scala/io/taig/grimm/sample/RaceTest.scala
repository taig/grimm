package io.taig.grimm.sample

import io.taig.grimm.Conflict
import io.taig.grimm.Held
import io.taig.grimm.scenario.BeforeAppend
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

/** Commands that race: each time, another command's append lands between one command's read and its append. */
object RaceTest extends ZIOSpecDefault:
  import RegistrationScenarios.*

  /** An in-memory backend that runs what `interleave` holds, once, right before the next append. */
  def interleaved(interleave: Ref[Task[Unit]]): Task[Backend.Factory[Task]] =
    MemoryDatabase.empty[Task].map(_.factory.map(BeforeAppend(_, interleave.getAndSet(ZIO.unit).flatten)))

  /** Ada registers for the keynote's only seat, while grace takes it between ada's read and her append. */
  def race(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
          )
          _ <- interleave.set(
            store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), byAda).unit
          )
          result <- store.execute(registerForSession)(register, byAda)
        yield result
    yield result

  /** Two first sign-ins of one identity, the other landing between this one's read and its append. Gives the other's
    * reply and this one's result.
    */
  def signIns(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      other <- Ref.make(Option.empty[UserId])
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        val signingIn = store.execute(signIn)(UserScenarios.adaSignsIn, UserScenarios.nobody)
        for
          _ <- interleave.set(signingIn.flatMap(result => other.set(result.toOption.map(_.reply))))
          result <- signingIn
        yield result
      other <- other.get
    yield (other, result)

  /** Two vouchers with one code, the other issued between this one's read and its append. The decision model doesn't
    * read vouchers, so only the guard's items in the append condition notice. Gives the other's reply and this one's
    * result.
    */
  def vouchers(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      other <- Ref.make(Option.empty[VoucherId])
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        val issuing = store.execute(issueVoucher)(IssueVoucher(devconf, VoucherScenarios.summer), byAda)
        for
          _ <- store.seed(byAda)(
            conferenceCreated(ConferenceScenarios.created),
            chairAppointed(ChairAppointed(devconf, ada))
          )
          _ <- interleave.set(issuing.flatMap(result => other.set(result.toOption.map(_.reply))))
          result <- issuing
        yield result
      other <- other.get
    yield (other, result)

  /** The two last administrators revoke each other: grace's revocation lands between ada's read and her append. The
    * decision model reads nothing, so only the guard's items in the append condition notice.
    */
  def revocations(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            administratorGranted(AdministratorGranted(ada)),
            administratorGranted(AdministratorGranted(grace))
          )
          _ <- interleave.set(store.execute(revokeAdministrator)(AdministratorRevoked(ada), byAda).unit)
          result <- store.execute(revokeAdministrator)(AdministratorRevoked(grace), byAda)
        yield result
    yield result

  /** The chair publishes the conference, while the speaker of its keynote is erased between the read and the append.
    * The input names neither the session nor the speaker: the decision found both in the steps before.
    */
  def publications(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            conferenceCreated(ConferenceScenarios.created),
            chairAppointed(ChairAppointed(devconf, ada)),
            sessionScheduled(ScheduleScenarios.withLinus)
          )
          _ <- interleave.set(store.execute(eraseSpeaker)(SpeakerErased(SessionScenarios.linus), byAda).unit)
          result <- store.execute(publishConference)(PublishingScenarios.publish, byAda)
        yield result
    yield result

  override def spec: Spec[TestEnvironment, Any] = suite("RaceTest")(
    test("a release racing another release of the last two holders is decided again and rejected"):
      revocations(Store.Settings.default).map(result =>
        assertTrue(result == Left(LastAdministrator.rejection(Held((), grace))))
      )
    ,
    test("without retries, the release racing the other release is a conflict"):
      revocations(Store.Settings(retries = 0)).map(result => assertTrue(result == Left(Conflict(1))))
    ,
    test("the race's loser is decided again and finds the session full"):
      race(Store.Settings.default).map(result => assertTrue(result == Left(SessionFull)))
    ,
    test("without retries, the loser's lost race is a conflict after one attempt"):
      race(Store.Settings(retries = 0)).map(result => assertTrue(result == Left(Conflict(1))))
    ,
    test("two first sign-ins of one identity make one user: the loser is decided again and finds it"):
      signIns(Store.Settings.default).map: (other, result) =>
        assertTrue(other.isDefined, result.map(_.reply) == Right(other.get), result.map(_.events) == Right(Nil))
    ,
    test("without retries, the second first sign-in of an identity is a conflict"):
      signIns(Store.Settings(retries = 0)).map((other, result) =>
        assertTrue(other.isDefined, result == Left(Conflict(1)))
      )
    ,
    test("a claim the decision model doesn't read conflicts with a racing claim, and is rejected when decided again"):
      vouchers(Store.Settings.default).map: (other, result) =>
        assertTrue(
          other.isDefined,
          result == Left(VoucherCodes.rejection(Held((VoucherScenarios.summer, devconf), other.get)))
        )
    ,
    test("without retries, the racing claim the guard read is a conflict"):
      vouchers(Store.Settings(retries = 0)).map((other, result) =>
        assertTrue(other.isDefined, result == Left(Conflict(1)))
      )
    ,
    test("a speaker erased while their conference is published makes the chair decide again, and find them missing"):
      publications(Store.Settings.default).map(result => assertTrue(result == Left(SpeakerMissing(keynote))))
    ,
    test("without retries, erasing a speaker while their conference is published is a conflict"):
      publications(Store.Settings(retries = 0)).map(result => assertTrue(result == Left(Conflict(1))))
  )
