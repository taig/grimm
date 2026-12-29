import sbtcrossproject.CrossProject

/** True on a CI runner, which has an order of magnitude less memory than a development machine and links every project
  * exactly once, so nothing it holds on to for a second run is ever read.
  */
val ci: Boolean = sys.env.contains("CI")

def module(identifier: Option[String], jvmOnly: Boolean = false): CrossProject = {
  val platforms = List(JVMPlatform) ++ (if (jvmOnly) Nil else List(JSPlatform))
  val project = CrossProject(identifier.getOrElse("root"), file(identifier.fold(".")("modules/" + _)))(platforms *)
    .crossType(CrossType.Pure)
    .withoutSuffixFor(JVMPlatform)
    .build()
    .settings(
      Compile / console / scalacOptions -= "-Wunused:all",
      // No limit of the compiler is raised here, such as `-Xmax-inlines`: Grimm's checks are expanded in the build of an
      // application, which has the default limits, and Grimm's own tests have to run into them first
      Compile / scalacOptions ++= "-source:future" :: "-rewrite" :: "-new-syntax" :: "-Wunused:all" :: Nil,
      // Every suite in every module runs on zio-test, so the framework is wired once here rather than per module
      libraryDependencies ++=
        "dev.zio" %% "zio-test" % Version.Zio % Test ::
          "dev.zio" %% "zio-test-sbt" % Version.Zio % Test ::
          Nil,
      name := "grimm" + identifier.fold("")("-" + _)
    )

  if (jvmOnly) project else project.jsSettings(scalaJSLinkerConfig ~= { _.withBatchMode(ci) })
}

/** The tests of a module that uses the shared Postgres container, run in a JVM of their own
  *
  * Testcontainers removes a container once the JVM that started it is gone, and the sbt server outlives its test runs.
  * sbt splits a forked module's suites over two JVMs unless told otherwise, which would start a container each. Within
  * the one JVM, suites still run in parallel.
  */
val forkedTests: Seq[Def.Setting[?]] = Def.settings(
  Test / fork := true,
  Test / testTopology := TestTopology.subprojectSplit(1)
)

// A linker holds the IR of its entire classpath. Two at once is what a runner with two cores would otherwise attempt,
// and one is what it can afford.
Global / concurrentRestrictions ++= (if (ci) Tags.limitAll(1) :: Nil else Nil)

inThisBuild(
  Def.settings(
    developers := List(Developer("taig", "Niklas Klein", "mail@taig.io", uri("https://taig.io/"))),
    dynverVTagPrefix := false,
    homepage := Some(uri("https://github.com/taig/grimm/")),
    licenses := List("MIT" -> uri("https://raw.githubusercontent.com/taig/grimm/main/LICENSE")),
    organization := "io.taig",
    // otter is published as snapshots only
    resolvers += Resolver.sonatypeCentralSnapshots,
    scalaVersion := Version.Scala3,
    versionScheme := Some("early-semver")
  )
)

lazy val root = module(identifier = None, jvmOnly = true)
  .enablePlugins(BlowoutYamlPlugin)
  .settings(noPublishSettings)
  .settings(
    blowoutGenerators ++= {
      val workflows = file(".github") / "workflows"

      BlowoutYamlGenerator.lzy(workflows / "main.yml", GithubActionsGenerator.main(Version.Java)) ::
        BlowoutYamlGenerator.lzy(workflows / "pull-request.yml", GithubActionsGenerator.pullRequest(Version.Java)) ::
        BlowoutYamlGenerator.lzy(workflows / "tag.yml", GithubActionsGenerator.tag(Version.Java)) ::
        Nil
    }
  )
  .aggregate(modules ++ jvmModules *)

/** Every module that cross builds: what there is to test, twice over. */
lazy val modules: List[CrossProject] = List(
  core,
  scenario
)

/** Every module that builds for the JVM only: the effectful ones (ADR 0012), which encrypt through the JDK, and the
  * sample.
  */
lazy val jvmModules: List[CrossProject] = List(
  sample,
  scenarioStore,
  scenarioZioTest,
  store,
  storeMemory,
  storePostgres
)

/** Declarations, the pure interpreter and the export document
  *
  * Pure: nothing effectful may enter here, neither cats-effect nor fs2, otel4s or ZIO. Schemas come from otter's JSON
  * alphabet, and the export's own JSON Schema from otter's renderer.
  */
lazy val core = module(identifier = Some("core"))
  .settings(
    libraryDependencies ++=
      "io.taig" %% "otter-core-java-time" % Version.Otter ::
        "io.taig" %% "otter-core-json" % Version.Otter ::
        "io.taig" %% "otter-core-json-schema" % Version.Otter ::
        "org.typelevel" %% "cats-core" % Version.Cats ::
        Nil
  )
  // Every event carries the instant it was recorded, and `now` is supplied as one, so `java.time` has to link on JS
  .jsSettings(libraryDependencies += "io.github.cquiroz" %% "scala-java-time" % Version.ScalaJavaTime)

/** The ports a backend and a key store implement, and the typed store that runs on them
  *
  * circe's `Json` is what crosses a backend, encoded through the declarations' otter schemas, and a personal value is
  * parsed again once it is decrypted. Executing a command mints random identifiers and nonces, which needs
  * `cats-effect-std` beyond the kernel. Personal values are encrypted with the JDK's AES-GCM.
  */
lazy val store = module(identifier = Some("store"), jvmOnly = true)
  .settings(
    libraryDependencies ++=
      "co.fs2" %% "fs2-core" % Version.Fs2 ::
        "io.circe" %% "circe-core" % Version.Circe ::
        "io.circe" %% "circe-parser" % Version.Circe ::
        "io.taig" %% "otter-core-json-circe" % Version.Otter ::
        "org.typelevel" %% "cats-effect-std" % Version.CatsEffect ::
        "org.typelevel" %% "otel4s-core" % Version.Otel4s ::
        Nil
  )
  .dependsOn(core)

/** The in-memory backend, held to the conformance suite in `scenario-store`'s test sources */
lazy val storeMemory = module(identifier = Some("store-memory"), jvmOnly = true)
  .dependsOn(store, scenarioStore % "test->test")

/** The Postgres backend on skunk, held to the conformance suite in `scenario-store`'s test sources, and to the same
  * lookup answers as the in-memory backend
  */
lazy val storePostgres = module(identifier = Some("store-postgres"), jvmOnly = true)
  .settings(forkedTests)
  .settings(
    libraryDependencies ++=
      "org.tpolecat" %% "skunk-circe" % Version.Skunk ::
        "org.tpolecat" %% "skunk-core" % Version.Skunk ::
        "org.testcontainers" % "testcontainers-postgresql" % Version.Testcontainers % Test ::
        Nil
  )
  .dependsOn(store, scenarioStore % "test->test", storeMemory % Test)

/** Scenarios as data, their typed builder and the Pure runner
  *
  * A scenario holds its payloads as circe `Json`, the same documents a backend moves, so encoding through the
  * declarations' otter schemas needs otter's circe interpreter here, where `core` stays free of any JSON library. A
  * payload crosses otter's dynamic JSON as `data`'s documents, which keep every decimal exact from 0.0.5 on.
  */
lazy val scenario = module(identifier = Some("scenario"))
  .settings(
    libraryDependencies ++=
      "io.taig" %% "data-circe" % Version.Data ::
        "io.taig" %% "otter-core-json-circe" % Version.Otter ::
        Nil
  )
  // Its tests run scenarios over the fixture event model in `core`'s test sources
  .dependsOn(core % "compile->compile;test->test")

/** The Store runner
  *
  * Its test sources hold the conformance suite every backend is held to. It lives here rather than in `store`'s,
  * because its scenarios run through the Store runner, and `store` test -> `scenario-store` -> `store` is a cycle.
  */
lazy val scenarioStore = module(identifier = Some("scenario-store"), jvmOnly = true)
  // The conformance suite runs on `zio-test` over `Task`, and scenarios over the fixture event model in `core`
  .settings(libraryDependencies += "dev.zio" %% "zio-interop-cats" % Version.ZioInteropCats % Test)
  .dependsOn(scenario % "compile->compile;test->test", store)

/** Runs scenarios on either runner as zio-test assertions, the Store runner on `Task` through `zio-interop-cats` */
lazy val scenarioZioTest = module(identifier = Some("scenario-zio-test"), jvmOnly = true)
  .settings(
    libraryDependencies ++=
      "dev.zio" %% "zio-interop-cats" % Version.ZioInteropCats ::
        "dev.zio" %% "zio-test" % Version.Zio ::
        Nil
  )
  .dependsOn(scenarioStore)

/** A conference, modelled with every feature Grimm has. Published nowhere. */
lazy val sample = module(identifier = Some("sample"), jvmOnly = true)
  .settings(noPublishSettings)
  .settings(forkedTests)
  // Its scenarios round-trip through JSON text
  .settings(libraryDependencies += "io.circe" %% "circe-parser" % Version.Circe % Test)
  .dependsOn(
    storeMemory,
    // The Postgres scenarios run on `store-postgres`'s shared test container
    storePostgres % "compile->compile;test->test",
    scenarioZioTest % Test
  )

// One CI job per platform. `testFull` because `test` in sbt 2 is testQuick and would report most of this as nothing to
// run. The JVM-only modules cannot be among `modules` -- that list is read at both platforms -- and are appended to the
// one alias that can run them.
addCommandAlias("testJVM", (modules.map(_.jvm.id) ++ jvmModules.map(_.jvm.id)).map(_ + "/testFull").mkString("; "))
addCommandAlias("testJS", modules.map(_.js.id + "/testFull").mkString("; "))

// PROTOTYPE, throwaway: how long the compiler takes for one model in each design. See
// modules/prototype-compile-time/README.md. Nothing aggregates these projects, so no other task compiles them.

/** A project of the prototype, whose compilation writes a profiler trace to `target/prototype-compile-time` */
def prototype(variant: String): Project =
  Project("prototype-" + variant, file("modules/prototype-compile-time/" + variant))
    .settings(noPublishSettings)
    .settings(
      Compile / scalacOptions ++=
        "-source:future" :: "-Wunused:all" :: "-Yprofile-enabled" ::
          s"-Yprofile-trace:${(ThisBuild / baseDirectory).value.getAbsolutePath}/target/prototype-compile-time/$variant.json" ::
          Nil,
      libraryDependencies ++=
        "dev.zio" %% "zio" % Version.Zio ::
          "dev.zio" %% "zio-interop-cats" % Version.ZioInteropCats ::
          Nil
    )

/** What the variants share and isn't measured: the replica store, its proofs, and the nominal read model */
lazy val prototypeReplica = Project("prototype-replica", file("modules/prototype-compile-time/replica"))
  .settings(noPublishSettings)
  .settings(Compile / scalacOptions += "-source:future")
  .dependsOn(store.jvm)

lazy val prototypeReal = prototype("real").dependsOn(prototypeReplica)
lazy val prototypeBuilder = prototype("builder").dependsOn(prototypeReplica)
lazy val prototypeCheapLooks = prototype("cheap-looks").dependsOn(prototypeReplica)
lazy val prototypeNominal = prototype("nominal").dependsOn(prototypeReplica)
