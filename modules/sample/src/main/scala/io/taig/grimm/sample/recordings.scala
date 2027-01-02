package io.taig.grimm.sample

import io.taig.grimm.*
import io.taig.grimm.sample.json.*
import io.taig.otter.Json

import java.time.Instant

// Recordings: the chair hands in the recording of a session, and a job has it transcribed by an external service, which
// takes minutes and is paid per recording.
//
// The sample's own terms:
//   - Recording: the video of a session, known by its address. The chair says from when it may be transcribed, as its
//     speaker can object until then, and how urgent it is. They withdraw it if the speaker does object.
//   - Transcript: what is said in a recording, as a text.

/** A recording, which its events concern and the list of recordings is kept by. */
val Recording = tagType("Recording", RecordingId.schema)

/** The chair handed in the `recording` of a session, found at `address`, to be transcribed from `due` on. Of those that
  * are due, the one with the highest `priority` comes first.
  */
final case class RecordingHandedIn(
    recording: RecordingId,
    session: SessionId,
    conference: ConferenceId,
    address: String,
    priority: Int,
    due: Instant
)

final case class RecordingWithdrawn(recording: RecordingId)

final case class RecordingTranscribed(recording: RecordingId, transcript: String)

/** The recording won't be transcribed, as that failed too often. */
final case class TranscriptionFailed(recording: RecordingId)

val recordingHandedIn = event("RecordingHandedIn")(
  (field("recording", RecordingId.schema) :*
    field("session", SessionId.schema) :*
    field("conference", ConferenceId.schema) :*
    field("address", string) :*
    field("priority", int) :*
    field("due", instant)).to[RecordingHandedIn]
).tags(event => (Recording.of(event.recording), Session.of(event.session), Conference.of(event.conference)))

val withdrawing: Json.Record[RecordingWithdrawn] =
  field("recording", RecordingId.schema).toRecord.to[RecordingWithdrawn]

val recordingWithdrawn = event("RecordingWithdrawn")(withdrawing).tags(event => Recording.of(event.recording))

val transcribing: Json.Record[RecordingTranscribed] =
  (field("recording", RecordingId.schema) :* field("transcript", string)).to[RecordingTranscribed]

val recordingTranscribed = event("RecordingTranscribed")(transcribing).tags(event => Recording.of(event.recording))

val failing: Json.Record[TranscriptionFailed] = field("recording", RecordingId.schema).toRecord.to[TranscriptionFailed]

val transcriptionFailed = event("TranscriptionFailed")(failing).tags(event => Recording.of(event.recording))

/** Where a recording that waits for its transcript is found, and which conference it is from. */
final case class Video(conference: ConferenceId, address: String)

/** A recording for as long as it waits for its transcript. */
val Untranscribed = projection("Untranscribed", by = Recording)(Option.empty[Video])
  .on(recordingHandedIn)((_, event) => Some(Video(event.data.conference, event.data.address)))
  .on(recordingWithdrawn)((_, _) => None)
  .on(recordingTranscribed)((_, _) => None)
  .on(transcriptionFailed)((_, _) => None)

final case class HandInRecording(session: SessionId, address: String, priority: Int, due: Instant)

/** The chair hands in the recording of a session of their conference that took place. Replies with the recording's id.
  */
val handInRecording = command[HandInRecording]("HandInRecording")
  .reads(SessionPlanning)(input => (session = input.session))
  .emits(recordingHandedIn)
  .rejects(Chairing.refusals, SessionNotFound)
  .supplies((recording = fresh(RecordingId.schema)))
  .decide: (input, state, supplied, author) =>
    for
      organizing <- state.organizing.toRight(SessionNotFound)
      _ <- Chairing.check(organizing, author)
      conference <- state.seats.conference.filter(state.seats.open).toRight(SessionNotFound)
    yield
      val recording = supplied.recording
      val handedIn =
        RecordingHandedIn(recording, input.session, conference, input.address, input.priority, input.due)
      Accept(List(recordingHandedIn(handedIn)), recording)
  .schemas(
    input = (field("session", SessionId.schema) :*
      field("address", string) :*
      field("priority", int) :*
      field("due", instant)).to[HandInRecording],
    reply = RecordingId.schema
  )

/** Nobody awaits a transcript of the recording: it was withdrawn, transcribed or given up already, or never handed in.
  */
val TranscriptNotAwaited = rejection("TranscriptNotAwaited")

/** What withdrawing a recording needs: the video, if it still waits for its transcript, and then the organizer's view
  * of the conference it is from.
  */
val RecordingPlanning = decisionModel("RecordingPlanning", (recording = Recording))
  .reads(parameters => (video = Untranscribed.of(parameters.recording)))
  .thenReads(state => (organizing = Organizing((conference = state.video.present.conference))))

/** The chair withdraws a recording of their conference that wasn't transcribed yet. */
val withdrawRecording = command[RecordingWithdrawn]("WithdrawRecording")
  .reads(RecordingPlanning)(input => (recording = input.recording))
  .emits(recordingWithdrawn)
  .rejects(Chairing.refusals, TranscriptNotAwaited)
  .decide: (input, state, _, author) =>
    for
      organizing <- state.organizing.toRight(TranscriptNotAwaited)
      _ <- Chairing.check(organizing, author)
    yield Accept(List(recordingWithdrawn(input)), ())
  .schemas(input = withdrawing)

/** Records the transcript of a recording that waits for one. */
val recordTranscript = command[RecordingTranscribed]("RecordTranscript")
  .reads(input => (video = Untranscribed.of(input.recording)))
  .emits(recordingTranscribed)
  .rejects(TranscriptNotAwaited)
  .decide: (input, state, _, _) =>
    Either.cond(state.video.isDefined, Accept(List(recordingTranscribed(input)), ()), TranscriptNotAwaited)
  .schemas(input = transcribing)

/** Records that a recording which waits for its transcript gets none. */
val recordTranscriptionFailure = command[TranscriptionFailed]("RecordTranscriptionFailure")
  .reads(input => (video = Untranscribed.of(input.recording)))
  .emits(transcriptionFailed)
  .rejects(TranscriptNotAwaited)
  .decide: (input, state, _, _) =>
    Either.cond(state.video.isDefined, Accept(List(transcriptionFailed(input)), ()), TranscriptNotAwaited)
  .schemas(input = failing)

/** What became of a recording that was handed in. */
enum RecordingStatus:
  case Waiting, Withdrawn, Transcribed, Failed

object RecordingStatus:
  val schema: Json.Enumeration[RecordingStatus] = enumeration(string):
    case RecordingStatus.Waiting     => "waiting"
    case RecordingStatus.Withdrawn   => "withdrawn"
    case RecordingStatus.Transcribed => "transcribed"
    case RecordingStatus.Failed      => "failed"

/** A recording as the chair's list shows it. It has no status as long as nobody handed it in, and nothing else here
  * means anything then. All of it is there at once after that, so a case of its own would say that better. But a lookup
  * filters and orders by paths into the state that every state has, and a projection has to start somewhere.
  */
final case class RecordingEntry(
    conference: Option[ConferenceId],
    session: Option[SessionId],
    priority: Int,
    due: Instant,
    status: Option[RecordingStatus]
)

val RecordingEntries = projection("Recordings", by = Recording)(
  RecordingEntry(conference = None, session = None, priority = 0, due = Instant.EPOCH, status = None)
)
  .on(recordingHandedIn): (_, event) =>
    RecordingEntry(
      Some(event.data.conference),
      Some(event.data.session),
      event.data.priority,
      event.data.due,
      Some(RecordingStatus.Waiting)
    )
  .on(recordingWithdrawn)((entry, _) => entry.copy(status = Some(RecordingStatus.Withdrawn)))
  .on(recordingTranscribed)((entry, _) => entry.copy(status = Some(RecordingStatus.Transcribed)))
  .on(transcriptionFailed)((entry, _) => entry.copy(status = Some(RecordingStatus.Failed)))

val recordingEntry: Json.Record[RecordingEntry] =
  (field("conference", ConferenceId.schema).nullable :*
    field("session", SessionId.schema).nullable :*
    field("priority", int) :*
    field("due", instant) :*
    field("status", RecordingStatus.schema).nullable).to[RecordingEntry]

/** Every recording that was handed in, listed by conference for its chair, who sees what waits and what became of the
  * others, or found by what is due, the most urgent first. Inline, as the job takes its rows from it: an async one
  * could still show a recording as waiting whose transcript is recorded.
  */
object Recordings extends ReadModel(RecordingEntries, recordingEntry, version = 1, Inline):
  val byConference =
    lookup(entry => (Equal(entry.conference, ConferenceId.schema), Ascending(entry.due, instant))).list
  val byUrgency =
    lookup(entry => (Equal(entry.status, RecordingStatus.schema), Descending(entry.priority, int))).due(entry =>
      entry.due
    )

/** What the transcriber is asked for: the video at `address`, and which recording that is. */
final case class TranscriptionRequest(recording: RecordingId, address: String)

final case class Transcript(text: String)

/** The external service that transcribes a video, which takes it minutes, and charges for each recording. It may be
  * asked for one again, as a job is at least once, so the request names the recording: that is how the service knows
  * that it was paid for it already.
  */
val Transcriber = port(
  "Transcriber",
  request = (field("recording", RecordingId.schema) :* field("address", string)).to[TranscriptionRequest],
  response = field("text", string).toRecord.to[Transcript]
)

/** Has every recording transcribed once it is due, the most urgent first. A job and no automation, because a recording
  * waits for days before it is, an urgent one passes the others, and the chair wants to see what waits.
  *
  * The list says which recording comes next, and the decision model where its video is. One that was withdrawn since it
  * was taken is skipped before the paid call. One that is withdrawn during the call makes `RecordTranscript` reject the
  * transcript as `TranscriptNotAwaited`, which the job drops. A recording that failed three times won't be transcribed,
  * which its chair sees on the list, so that they can hand in another one.
  */
val transcribeRecording = job("TranscribeRecording")
  .takes(Recordings.byUrgency)(RecordingStatus.Waiting)
  .reads(row => (video = Untranscribed.of(row.key)))
  .calls(Transcriber)((row, state) => state.video.map(video => TranscriptionRequest(row.key, video.address)))
  .issues(recordTranscript)((row, _, transcript) => Some(RecordingTranscribed(row.key, transcript.text)))
  .drops(TranscriptNotAwaited)
  .givesUp(attempts = 3)(recordTranscriptionFailure)((row, _) => TranscriptionFailed(row.key))
  .metadata(_ => Author(user = None))
