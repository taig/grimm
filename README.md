# Grimm

Event sourcing for Scala 3, built on [Dynamic Consistency Boundaries](https://dcb.events) (DCB). You declare your domain
as data: events, commands, constraints, read models, automations and jobs. Grimm interprets that declaration, in memory
for fast tests and on Postgres in production.

> [!WARNING]
> Grimm is a highly experimental work in progress, and nothing uses it yet. It is published as snapshots only, and any
> release may break its API or its storage format.

## Why Grimm

- **No aggregates.** Each command declares which events its decision depends on. A single command can check the seats of
  a course and the timetable of a student, and only conflicts with commands that change one of the two.
- **The domain, and nothing else.** Commands and projections are pure functions. Tables, indexes, transactions, retries
  and checkpoints are Grimm's concern.
- **One model, checked early.** The whole bounded context is one value. Much of what can be wrong with it doesn't
  compile, such as a command that emits an unknown event, or an automation or a job whose port isn't bound. The rest is
  refused before a store opens.
- **Tests without a database.** The in-memory store is held to the same conformance suite as the Postgres store.
- **The full history, and still erasure.** Events are never changed or deleted. Personal values are encrypted with a key
  per person, and erasing the person destroys the key.

## Installation

Grimm needs Scala 3 and Java 17 or newer. Its Postgres store is tested against PostgreSQL 18.

```scala
resolvers += Resolver.sonatypeCentralSnapshots

val GrimmVersion = "<version>"

libraryDependencies ++= Seq(
  "io.taig" %% "grimm-store-memory" % GrimmVersion,
  "io.taig" %% "grimm-store-postgres" % GrimmVersion,
  "io.taig" %% "grimm-scenario-zio-test" % GrimmVersion % Test
)
```

The [snapshot repository](https://central.sonatype.com/repository/maven-snapshots/io/taig/grimm-core_3/maven-metadata.xml)
lists the published versions.

## Getting started

The example is a school whose students enroll in courses. A course has a limited number of seats, and a student takes at
most five courses.

### 1. Declare the identifiers

Schemas come from [otter](https://github.com/taig/otter). The identifiers are in a file of their own, because an opaque
type is transparent to every top-level definition beside it.

```scala
// ids.scala
package courses

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

import java.util.UUID

opaque type CourseId = UUID

object CourseId:
  def apply(value: UUID): CourseId = value
  val schema: Json.Primitive.Text[CourseId] = uuid

opaque type StudentId = UUID

object StudentId:
  def apply(value: UUID): StudentId = value
  val schema: Json.Primitive.Text[StudentId] = uuid
```

### 2. Declare the event model

```scala
// model.scala
package courses

import io.taig.grimm.*
import io.taig.otter.component.JsonComponent.*

// Metadata is recorded with every event: here, who caused it
final case class Author(name: String)

given Metadata[Author] = metadata(field("name", string).toRecord.to[Author])

// Tags name what an event concerns
val Course = tagType("Course", CourseId.schema)
val Student = tagType("Student", StudentId.schema)
val Title = tagType("Title", string)

// Events
final case class CourseOpened(course: CourseId, title: String, capacity: Int)

final case class StudentEnrolled(course: CourseId, student: StudentId)

val courseOpened = event("CourseOpened")(
  (field("course", CourseId.schema) :* field("title", string) :* field("capacity", int)).to[CourseOpened]
).tags(event => (Course.of(event.course), Title.of(event.title)))

val studentEnrolled = event("StudentEnrolled")(
  (field("course", CourseId.schema) :* field("student", StudentId.schema)).to[StudentEnrolled]
).tags(event => (Course.of(event.course), Student.of(event.student)))

// Projections fold events into state: here, one state per course and one per student
final case class Seats(capacity: Int, taken: Int)

val CourseSeats = projection("CourseSeats", by = Course)(Option.empty[Seats])
  .on(courseOpened)((_, event) => Some(Seats(event.data.capacity, taken = 0)))
  .on(studentEnrolled)((seats, _) => seats.map(seats => seats.copy(taken = seats.taken + 1)))

val StudentCourses = projection("StudentCourses", by = Student)(List.empty[CourseId])
  .on(studentEnrolled)((courses, event) => courses :+ event.data.course)

// A constraint guards every command that emits one of its claims: here, two courses can't share a title
val CourseTitle = unique("CourseTitle", value = Title, holder = Course)
  .claimedBy(courseOpened)(value = _.title, holder = _.course)
  .rejects("TitleTaken")

// Commands decide on what they read, and either emit events or refuse
val openCourse = command[CourseOpened]("OpenCourse")
  .emits(courseOpened)
  .decide((input, _, _, _) => Right(Accept(List(courseOpened(input)), ())))

val CourseNotFound = rejection("CourseNotFound")
val CourseFull = rejection("CourseFull")
val AlreadyEnrolled = rejection("AlreadyEnrolled")
val TooManyCourses = rejection("TooManyCourses")

val enroll = command[StudentEnrolled]("Enroll")
  .reads(input => (seats = CourseSeats.of(input.course), courses = StudentCourses.of(input.student)))
  .emits(studentEnrolled)
  .rejects(CourseNotFound, CourseFull, AlreadyEnrolled, TooManyCourses)
  .decide: (input, state, _, _) =>
    state.seats match
      case None                                            => Left(CourseNotFound)
      case Some(_) if state.courses.contains(input.course) => Left(AlreadyEnrolled)
      case Some(_) if state.courses.size >= 5              => Left(TooManyCourses)
      case Some(seats) if seats.taken >= seats.capacity    => Left(CourseFull)
      case Some(_)                                         => Right(Accept(List(studentEnrolled(input)), ()))
  .schemas(
    input = (field("course", CourseId.schema) :* field("student", StudentId.schema)).to[StudentEnrolled]
  )

// A read model stores a projection's state. Inline, it is updated in the same commit as the events
val MyCourses = readModel(StudentCourses, collection.list(CourseId.schema), version = 1, Inline)

val seats = (field("capacity", int) :* field("taken", int)).to[Seats]

// One with lookups is an object, and each lookup a val in it: here, the courses with the most seats taken first
object Popularity extends ReadModel(CourseSeats, seats.nullable, version = 1, Inline):
  val byTaken = lookup(seats => Descending(seats.present.taken, int)).list

// The event model is all of it, as one value
val courses = EventModel("Courses")(
  Events(courseOpened, studentEnrolled),
  constraints = CourseTitle,
  commands = (openCourse, enroll),
  readModels = (MyCourses, Popularity)
)
```

`enroll` reads two projections, and that is its consistency boundary. If somebody else takes a seat in the course, or the
student enrolls elsewhere before it appends, it reads and decides again. Other courses and students don't matter to it.

### 3. Run it

```scala
// Main.scala
package courses

import cats.effect.IO
import cats.effect.IOApp
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*

import java.util.UUID

object Main extends IOApp.Simple:
  val scala = CourseId(UUID.fromString("00000000-0000-0000-0000-0000000000c1"))
  val ada = StudentId(UUID.fromString("00000000-0000-0000-0000-0000000000a1"))
  val author = Author("ada")

  override val run: IO[Unit] = Store
    .memory[IO](courses)
    .use: store =>
      for
        _ <- store.execute(openCourse)(CourseOpened(scala, "Scala", capacity = 20), author)
        enrolled <- store.execute(enroll)(StudentEnrolled(scala, ada), author)
        _ <- enrolled match
          case Right(_)       => IO.println("Enrolled")
          case Left(rejected) => IO.println(s"Refused: ${rejected.rejection.name}")
        mine <- store.get(MyCourses, ada)
        _ <- IO.println(s"Courses: ${mine.size}")
        popular <- store.lookup(Popularity.byTaken)(())
        _ <- IO.println(s"Seats taken: ${popular.flatMap(_.state).map(_.taken)}")
      yield ()
```

On Postgres, only the way the store is opened changes. It creates its schema and tables itself:

```scala
// database.scala
package courses

import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.store.Store
import io.taig.grimm.store.postgres.*

val config = PostgresConfig(
  host = "localhost",
  port = 5432,
  database = "courses",
  user = "courses",
  password = "courses"
)

val database: Resource[IO, Store[IO, courses.type]] =
  Store.postgres[IO](courses, config).flatTap(_.runners)
```

`runners` keeps asynchronous read models up to date, runs automations and jobs, and erases personal data. This model needs
none of that yet. If its automations or jobs called ports, `runners` would take a handler for each of them. Every node may
start the runners: one of them runs them at a time, and the others stand by. Once there is nothing to do, they ask the
database for nothing.

### 4. Test it

A scenario is an example of the domain's behaviour, written as data. The same one runs against the pure interpreter and
against a store:

```scala
// EnrollTest.scala
package courses

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario
import io.taig.grimm.scenario.ziotest.Scenarios
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.Task
import zio.interop.catz.*
import zio.test.*

import java.util.UUID

object EnrollTest extends ZIOSpecDefault:
  val scala = CourseId(UUID.fromString("00000000-0000-0000-0000-0000000000c1"))
  val ada = StudentId(UUID.fromString("00000000-0000-0000-0000-0000000000a1"))
  val grace = StudentId(UUID.fromString("00000000-0000-0000-0000-0000000000a2"))

  val scenarios: List[Scenario.Command] = List(
    scenario(enroll, "A student takes a free seat")
      .givenEvents(courseOpened(CourseOpened(scala, "Scala", capacity = 1)))
      .when(StudentEnrolled(scala, ada), Author("ada"))
      .thenAccepted(List(studentEnrolled(StudentEnrolled(scala, ada))), ()),
    scenario(enroll, "A full course takes nobody else")
      .givenEvents(
        courseOpened(CourseOpened(scala, "Scala", capacity = 1)),
        studentEnrolled(StudentEnrolled(scala, ada))
      )
      .when(StudentEnrolled(scala, grace), Author("grace"))
      .thenRejected(CourseFull)
  )

  override val spec: Spec[TestEnvironment, Any] = suite("Enroll")(
    Scenarios.pure(courses)(scenarios*),
    Scenarios.store(courses, Store.memory[Task](courses))(scenarios*)
  )
```

## Features

The [sample](modules/sample/src/main/scala/io/taig/grimm/sample) models a conference with every feature Grimm has. Its
[scenarios](modules/sample/src/test/scala/io/taig/grimm/sample) show how each of them behaves.

| Feature | What it does | In the sample |
| --- | --- | --- |
| Constraints | Keep at most one, or at least one, holder per value, across all commands | [conferences.scala](modules/sample/src/main/scala/io/taig/grimm/sample/conferences.scala), [users.scala](modules/sample/src/main/scala/io/taig/grimm/sample/users.scala) |
| Decision models | Name what several commands read, and read in steps that depend on each other | [registration.scala](modules/sample/src/main/scala/io/taig/grimm/sample/registration.scala) |
| Read models | Are updated inline or asynchronously, read as a command left them, and rebuilt from the events for a new version | [agenda.scala](modules/sample/src/main/scala/io/taig/grimm/sample/agenda.scala) |
| Lookups | Find rows by equality, range, text beginnings, nearness or overlap, by what they don't hold, or by being due, the most urgent first, with ordering, paging and counts. Each is a `val` of its read model's object | [conferences.scala](modules/sample/src/main/scala/io/taig/grimm/sample/conferences.scala) |
| Automations | React to events at least once, by calling a port, issuing a command, or both. An event that fails is tried again, for good or for as long as the automation declares, and holds up no other | [abstracts.scala](modules/sample/src/main/scala/io/taig/grimm/sample/abstracts.scala) |
| Jobs | Work off the rows of a read model that are due, the most urgent first, by calling a port if they have one and issuing a command. A row that fails as often as the job declares is given up with a command that records it | [recordings.scala](modules/sample/src/main/scala/io/taig/grimm/sample/recordings.scala) |
| Event versions | Read events of an older shape through upcasters | [registration.scala](modules/sample/src/main/scala/io/taig/grimm/sample/registration.scala) |
| Erasure | Makes a person's data unreadable, in events and read models | [users.scala](modules/sample/src/main/scala/io/taig/grimm/sample/users.scala) |

For running a store, Grimm also has:

- **Imports** of the history an application had before Grimm.
- **Deploys beside the running version.** A new version builds its read models first and then takes the store over. Only
  a release of Grimm that migrates its own tables has to build while nobody serves.
- **Typed signals and a status** instead of log lines. The status shows what keeps failing and since when, and
  whether each job keeps up. Neither ever holds event data, but the key of a row that a job works on.

Erasure has limits, such as backups that still hold a key. Read [what it doesn't cover](docs/erasure.md) before you rely
on it.

## Modules

| Artifact | Contents | Platforms |
| --- | --- | --- |
| `grimm-core` | The declarations and the pure interpreter | JVM, JS |
| `grimm-store` | The typed store, and the ports that a backend implements | JVM |
| `grimm-store-memory` | The in-memory store | JVM |
| `grimm-store-postgres` | The Postgres store, on [skunk](https://typelevel.org/skunk/) | JVM |
| `grimm-scenario` | Scenarios, and the runner on the pure interpreter | JVM, JS |
| `grimm-scenario-store` | The runner of scenarios on a store | JVM |
| `grimm-scenario-zio-test` | Scenarios as zio-test suites | JVM |

The stores work with any effect type that has a cats-effect `Async`, such as `IO`, or ZIO's `Task` through
`zio-interop-cats`.

## Documentation

- [Glossary](GLOSSARY.md): what every term means
- [Operating a store](docs/operations.md): importing, deploying, rolling back, automations and jobs, sizing, and what to do
  when something is wrong
- [Erasure](docs/erasure.md): what erasing a person does, and what it leaves untouched
- [Decision records](docs/adr): why Grimm is the way it is

## Development

The build needs [sbt](https://www.scala-sbt.org) and a JDK. The tests of the Postgres store and of the sample also need
Docker, as they start a PostGIS container.

| Command | What it does |
| --- | --- |
| `sbt testJVM` | Runs all tests on the JVM |
| `sbt testJS` | Runs the tests of `core` and `scenario` on Scala.js, which needs Node.js |
| `sbt "core/testFull; scenario/testFull; store-memory/testFull"` | Runs the tests that need no Docker |
| `sbt "scalafmtAll; scalafixCheckAll"` | Formats the code and checks it with scalafix |
| `sbt blowoutGenerate` | Writes the GitHub workflows from [their definition](project/GithubActionsGenerator.scala) |

[AGENTS.md](AGENTS.md) holds the coding guidelines. A change that reverses a design decision comes with a new decision
record.

## License

[MIT](LICENSE)
