package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.Port
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Store
import io.taig.grimm.store.Tried
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.*

import java.util.UUID

/** The sample's job end to end, where one attempt of a scenario can't show it: what it takes next and when, how often
  * it tries, and what becomes of a recording that is withdrawn while the transcriber works on it. The transcriber is a
  * fake that records what it was asked for, and the clock is the test's.
  */
object TranscriptionTest extends ZIOSpecDefault:
  import AutomationTest.{recording, unexpected}
  import RecordingScenarios.*
  import RegistrationScenarios.{ada, byAda, devconf, workshop}

  /** The ports of the conference for a test that expects nothing but transcriptions, which `transcribe` answers. */
  def transcribing(transcribe: Transcriber.Handler[Task]) = (
    Mailer = unexpected[Mail, Unit]("Mailer"),
    Transcriber = transcribe,
    Translator = unexpected[TranslationRequest, Translation]("Translator")
  )

  def transcribe(request: TranscriptionRequest): Task[Transcript] =
    ZIO.succeed(Transcript(s"What is said at ${request.address}"))

  /** What the chair's list says of each recording of DevConf. */
  def statuses(store: Store[Task, conferenceModel.type]): Task[List[(RecordingId, Option[RecordingStatus])]] =
    store.lookup(Recordings.byConference)(devconf).map(_.map(row => row.key -> row.state.status))

  def transcriptions(acquire: Resource[Task, Store[Task, conferenceModel.type]]): Spec[Any, Throwable] =
    suite("transcriptions")(
      test("recordings wait until they are due, and then the most urgent one is transcribed first"):
        val later = RecordingId(UUID(0, 0xf3))
        acquire.use: store =>
          for
            (requests, transcriber) <- recording(transcribe)
            _ <- store.seed(byAda)(
              recordingHandedIn(handedIn(take)),
              recordingHandedIn(handedIn(retake, workshop, priority = 2)),
              recordingHandedIn(handedIn(later, priority = 3, due = nextWeek.plusSeconds(60)))
            )
            early <- TestClock.setTime(nextWeek.minusSeconds(1)) *> store.settle(transcribing(transcriber))
            before <- requests.get
            due <- TestClock.setTime(nextWeek) *> store.settle(transcribing(transcriber))
            after <- requests.get
            listed <- statuses(store)
          yield assertTrue(
            List(early, due).forall(_ == Settled(Nil)),
            before.isEmpty,
            after.map(_.recording) == List(retake, take),
            listed.toMap == Map(
              take -> Some(RecordingStatus.Transcribed),
              retake -> Some(RecordingStatus.Transcribed),
              later -> Some(RecordingStatus.Waiting)
            )
          )
      ,
      test("a recording that fails three times is given up, which the chair sees, and the others are transcribed"):
        acquire.use: store =>
          for
            (requests, transcriber) <- recording: (request: TranscriptionRequest) =>
              if request.recording == take then ZIO.fail(IllegalStateException("The video has no sound"))
              else transcribe(request)
            _ <- store.seed(byAda)(
              recordingHandedIn(handedIn(take, priority = 2)),
              recordingHandedIn(handedIn(retake, workshop))
            )
            first <- TestClock.setTime(nextWeek) *> store.settle(transcribing(transcriber))
            second <- TestClock.adjust(1.second) *> store.settle(transcribing(transcriber))
            waiting <- statuses(store)
            third <- TestClock.adjust(2.seconds) *> store.settle(transcribing(transcriber))
            settled <- statuses(store)
            fourth <- TestClock.adjust(1.day) *> store.settle(transcribing(transcriber))
            asked <- requests.get
          yield assertTrue(
            List(first, second, third, fourth).map(_.failed.map(_.failures)) == List(List(1), List(2), List(3), Nil),
            third.failed.map(_.tried).forall { case row: Tried.Row => row.key == List(take.toString); case _ => false },
            waiting.toMap == Map(take -> Some(RecordingStatus.Waiting), retake -> Some(RecordingStatus.Transcribed)),
            settled.toMap == Map(take -> Some(RecordingStatus.Failed), retake -> Some(RecordingStatus.Transcribed)),
            asked.map(_.recording) == List(take, retake, take, take)
          )
      ,
      test("a transcriber that asks to be left alone is asked for nothing until then, which costs no attempt"):
        acquire.use: store =>
          val until = nextWeek.plusSeconds(600)
          for
            busy <- Ref.make(true)
            (requests, transcriber) <- recording: (request: TranscriptionRequest) =>
              ZIO.whenZIO(busy.get)(ZIO.fail(Port.NotNow(Some(until)))) *> transcribe(request)
            _ <- store.seed(byAda)(
              recordingHandedIn(handedIn(take)),
              recordingHandedIn(handedIn(retake, workshop))
            )
            refused <- TestClock.setTime(nextWeek) *> store.settle(transcribing(transcriber))
            paused <- TestClock.adjust(9.minutes) *> store.settle(transcribing(transcriber))
            asked <- requests.get
            _ <- busy.set(false)
            resumed <- TestClock.adjust(1.minute) *> store.settle(transcribing(transcriber))
            listed <- statuses(store)
          yield assertTrue(
            List(refused, paused).forall(settled =>
              settled.failed.isEmpty && settled.paused.map(_.until) == List(until)
            ),
            asked.size == 1,
            resumed == Settled(Nil),
            listed.forall((_, status) => status.contains(RecordingStatus.Transcribed))
          )
      ,
      test("a recording that is withdrawn during the call drops its transcript, and that is no failure"):
        acquire.use: store =>
          // Its speaker objects while the transcriber works on it
          val objecting = (request: TranscriptionRequest) =>
            store.execute(withdrawRecording)(RecordingWithdrawn(request.recording), byAda) *> transcribe(request)
          for
            (requests, transcriber) <- recording(objecting)
            _ <- store.seed(byAda)(
              conferenceCreated(ConferenceScenarios.created),
              chairAppointed(ChairAppointed(devconf, ada)),
              recordingHandedIn(handedIn(take))
            )
            settled <- TestClock.setTime(nextWeek) *> store.settle(transcribing(transcriber))
            listed <- statuses(store)
            asked <- requests.get
          yield assertTrue(
            settled == Settled(Nil),
            listed == List(take -> Some(RecordingStatus.Withdrawn)),
            asked.map(_.recording) == List(take)
          )
    )

  override val spec: Spec[TestEnvironment, Any] = suite("TranscriptionTest")(
    suite("memory")(transcriptions(Store.memory[Task](conferenceModel))),
    suite("postgres")(
      transcriptions(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _)))
    ) @@ TestAspect.tag("postgres")
  )
