package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.time.Instant
import java.util.UUID

/** Examples of handing in the recording of a session, and of the job that has it transcribed. */
object RecordingScenarios:
  import RegistrationScenarios.{byAda, devconf, grace, keynote, morning, otherconf, workshop}
  import SessionScenarios.organized

  val take: RecordingId = RecordingId(UUID.fromString("00000000-0000-0000-0000-0000000000f1"))
  val retake: RecordingId = RecordingId(UUID.fromString("00000000-0000-0000-0000-0000000000f2"))

  /** A week after the keynote, until when its speaker can object to the recording. */
  val nextWeek: Instant = Instant.parse("2026-05-11T09:00:00Z")

  val automatic: Author = Author(user = None)

  def addressOf(recording: RecordingId): String = s"https://video.example.com/$recording"

  def handedIn(
      recording: RecordingId,
      session: SessionId = keynote,
      conference: ConferenceId = devconf,
      priority: Int = 1,
      due: Instant = nextWeek
  ): RecordingHandedIn = RecordingHandedIn(recording, session, conference, addressOf(recording), priority, due)

  /** DevConf, chaired by ada, with the keynote scheduled. */
  val scheduled: List[io.taig.grimm.Emitted[String]] =
    organized :+ sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 100))

  val handingIn: HandInRecording = HandInRecording(keynote, addressOf(take), priority = 1, due = nextWeek)

  val commands: List[Scenario.Command] = List(
    scenario(handInRecording, "The chair hands in the recording of a session of their conference")
      .givenEvents(scheduled*)
      .when(handingIn, byAda, (recording = take))
      .thenAccepted(List(recordingHandedIn(handedIn(take))), take),
    scenario(handInRecording, "Only the chair hands in a recording")
      .givenEvents(scheduled*)
      .when(handingIn, Author(user = Some(grace)), (recording = take))
      .thenRejected(Chairing.NotChair),
    scenario(handInRecording, "A cancelled session has no recording")
      .givenEvents((scheduled :+ sessionCancelled(SessionCancelled(keynote, devconf, morning.start)))*)
      .when(handingIn, byAda, (recording = take))
      .thenRejected(SessionNotFound),
    scenario(withdrawRecording, "The chair withdraws a recording that its speaker objected to")
      .givenEvents((scheduled :+ recordingHandedIn(handedIn(take)))*)
      .when(RecordingWithdrawn(take), byAda)
      .thenAccepted(List(recordingWithdrawn(RecordingWithdrawn(take)))),
    scenario(withdrawRecording, "Only the chair withdraws a recording")
      .givenEvents((scheduled :+ recordingHandedIn(handedIn(take)))*)
      .when(RecordingWithdrawn(take), Author(user = Some(grace)))
      .thenRejected(Chairing.NotChair),
    scenario(withdrawRecording, "A recording that was transcribed can't be withdrawn anymore")
      .givenEvents(
        (scheduled ++ List(
          recordingHandedIn(handedIn(take)),
          recordingTranscribed(RecordingTranscribed(take, "Good morning!"))
        ))*
      )
      .when(RecordingWithdrawn(take), byAda)
      .thenRejected(TranscriptNotAwaited),
    scenario(recordTranscript, "The transcript of a recording is recorded")
      .givenEvents(recordingHandedIn(handedIn(take)))
      .when(RecordingTranscribed(take, "Good morning!"), automatic)
      .thenAccepted(List(recordingTranscribed(RecordingTranscribed(take, "Good morning!")))),
    scenario(recordTranscript, "Nobody awaits the transcript of a recording that was withdrawn")
      .givenEvents(recordingHandedIn(handedIn(take)), recordingWithdrawn(RecordingWithdrawn(take)))
      .when(RecordingTranscribed(take, "Good morning!"), automatic)
      .thenRejected(TranscriptNotAwaited),
    scenario(recordTranscriptionFailure, "A recording that couldn't be transcribed is recorded as such")
      .givenEvents(recordingHandedIn(handedIn(take)))
      .when(TranscriptionFailed(take), automatic)
      .thenAccepted(List(transcriptionFailed(TranscriptionFailed(take)))),
    scenario(recordTranscriptionFailure, "A recording that was transcribed meanwhile didn't fail")
      .givenEvents(
        recordingHandedIn(handedIn(take)),
        recordingTranscribed(RecordingTranscribed(take, "Good morning!"))
      )
      .when(TranscriptionFailed(take), automatic)
      .thenRejected(TranscriptNotAwaited)
  )

  /** What the list of recordings shows of `recording`. */
  def entry(recording: RecordingHandedIn, status: RecordingStatus): RecordingEntry = RecordingEntry(
    Some(recording.conference),
    Some(recording.session),
    recording.priority,
    recording.due,
    Some(status)
  )

  val urgent: RecordingHandedIn = handedIn(retake, workshop, priority = 2, due = nextWeek.plusSeconds(60))

  val reads: List[Scenario.Read] = List(
    scenario(Recordings, "The recordings that wait and are due are found, the most urgent first")
      .givenEvents(byAda)(recordingHandedIn(handedIn(take)), recordingHandedIn(urgent))
      .thenFound(Recordings.byUrgency)(
        (RecordingStatus.Waiting, urgent.due),
        List(entry(urgent, RecordingStatus.Waiting), entry(handedIn(take), RecordingStatus.Waiting))
      ),
    scenario(Recordings, "A recording isn't due before its time, however urgent it is")
      .givenEvents(byAda)(recordingHandedIn(handedIn(take)), recordingHandedIn(urgent))
      .thenFound(Recordings.byUrgency)(
        (RecordingStatus.Waiting, nextWeek),
        List(entry(handedIn(take), RecordingStatus.Waiting))
      ),
    scenario(Recordings, "The recordings of a conference are listed with what became of each, those due first before")
      .givenEvents(byAda)(
        recordingHandedIn(urgent),
        recordingHandedIn(handedIn(take)),
        recordingHandedIn(handedIn(RecordingId(UUID(0, 0xf3)), conference = otherconf)),
        transcriptionFailed(TranscriptionFailed(take))
      )
      .thenFound(Recordings.byConference)(
        devconf,
        List(entry(handedIn(take), RecordingStatus.Failed), entry(urgent, RecordingStatus.Waiting))
      )
  )

  val requested: TranscriptionRequest = TranscriptionRequest(take, addressOf(take))

  private val transcribes = scenario(transcribeRecording, _: String)
    .givenEvents(byAda)(recordingHandedIn(handedIn(take)))

  /** What one attempt at a recording leads to. That the transcript of one which is withdrawn meanwhile is dropped is in
    * [[TranscriptionTest]], as a scenario's history doesn't change while the job works.
    */
  val attempts: List[Scenario.Attempt] = List(
    transcribes("A recording that is due is transcribed, and the transcript recorded")
      .whenAttempted(take, at = nextWeek)
      .answering(requested, Transcript("Good morning!"))
      .thenIssued(requested, List(recordingTranscribed(RecordingTranscribed(take, "Good morning!"))), automatic),
    transcribes("A recording isn't transcribed while its speaker can still object")
      .whenAttempted(take, at = nextWeek.minusSeconds(1))
      .thenIdle,
    transcribes("A recording that was withdrawn isn't transcribed")
      .givenEvents(byAda)(recordingWithdrawn(RecordingWithdrawn(take)))
      .whenAttempted(take, at = nextWeek)
      .thenIdle,
    transcribes("A recording is transcribed once")
      .givenEvents(automatic)(recordingTranscribed(RecordingTranscribed(take, "Good morning!")))
      .whenAttempted(take, at = nextWeek)
      .thenIdle,
    transcribes("A transcriber that doesn't answer fails the attempt")
      .whenAttempted(take, at = nextWeek)
      .thenUnanswered(requested)
  )

  /** What follows once the last attempt at a recording failed. */
  val givingUp: List[Scenario.GivingUp] = List(
    transcribes("A recording whose last attempt failed is recorded as one that won't be transcribed")
      .whenGivenUp(take, at = nextWeek)
      .thenIssued(List(transcriptionFailed(TranscriptionFailed(take))), automatic),
    transcribes("A recording that was withdrawn before it was given up didn't fail")
      .givenEvents(byAda)(recordingWithdrawn(RecordingWithdrawn(take)))
      .whenGivenUp(take, at = nextWeek)
      .thenIdle
  )
