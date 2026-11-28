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
      Compile / scalacOptions ++= "-source:future" :: "-rewrite" :: "-new-syntax" :: "-Wunused:all" ::
        "-Xmax-inlines" :: "64" :: Nil,
      // Every suite in every module runs on zio-test, so the framework is wired once here rather than per module
      libraryDependencies ++=
        "dev.zio" %% "zio-test" % Version.Zio % Test ::
          "dev.zio" %% "zio-test-sbt" % Version.Zio % Test ::
          Nil,
      name := "grimm" + identifier.fold("")("-" + _)
    )

  if (jvmOnly) project else project.jsSettings(scalaJSLinkerConfig ~= { _.withBatchMode(ci) })
}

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
  geo,
  scenario,
  scenarioStore,
  scenarioZioTest,
  store,
  storeMemory
)

/** Every module that builds for the JVM only, because it talks to Postgres or is the sample. */
lazy val jvmModules: List[CrossProject] = List(
  geoPostgres,
  sample,
  storePostgres,
  storePostgresTestkit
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

/** The ports a backend implements and the typed store that runs on them
  *
  * circe's `Json` is what crosses a backend, encoded through the declarations' otter schemas. Executing a command mints
  * random identifiers, which needs `cats-effect-std` beyond the kernel.
  */
lazy val store = module(identifier = Some("store"))
  .settings(
    libraryDependencies ++=
      "co.fs2" %% "fs2-core" % Version.Fs2 ::
        "io.circe" %% "circe-core" % Version.Circe ::
        "io.taig" %% "otter-core-json-circe" % Version.Otter ::
        "org.typelevel" %% "cats-effect-std" % Version.CatsEffect ::
        "org.typelevel" %% "otel4s-core" % Version.Otel4s ::
        Nil
  )
  .dependsOn(core)

/** The in-memory backend, held to the conformance suite in `scenario-store`'s test sources */
lazy val storeMemory = module(identifier = Some("store-memory"))
  .dependsOn(store, scenarioStore % "test->test")

/** The Postgres backend on skunk, held to the conformance suite in `scenario-store`'s test sources */
lazy val storePostgres = module(identifier = Some("store-postgres"), jvmOnly = true)
  .settings(
    libraryDependencies ++=
      "org.tpolecat" %% "skunk-circe" % Version.Skunk ::
        "org.tpolecat" %% "skunk-core" % Version.Skunk ::
        "org.testcontainers" % "testcontainers-postgresql" % Version.Testcontainers % Test ::
        Nil
  )
  .dependsOn(store, scenarioStore % "test->test")

/** The agreement kit that holds a lookup kind's in-memory and Postgres implementations to the same results */
lazy val storePostgresTestkit = module(identifier = Some("store-postgres-testkit"), jvmOnly = true)
  .settings(
    libraryDependencies ++=
      "dev.zio" %% "zio-test" % Version.Zio ::
        "org.testcontainers" % "testcontainers-postgresql" % Version.Testcontainers ::
        Nil
  )
  .dependsOn(storePostgres)

/** Points and the `Near` lookup kind, with its in-memory implementation */
lazy val geo = module(identifier = Some("geo"))
  .dependsOn(core)

/** `Near` on PostGIS, as SQL templates only: no driver dependency */
lazy val geoPostgres = module(identifier = Some("geo-postgres"), jvmOnly = true)
  .dependsOn(geo)

/** Scenarios as data, their typed builder and the Pure runner
  *
  * A scenario holds its payloads as circe `Json`, the same documents a backend moves, so encoding through the
  * declarations' otter schemas needs otter's circe interpreter here, where `core` stays free of any JSON library.
  */
lazy val scenario = module(identifier = Some("scenario"))
  .settings(libraryDependencies += "io.taig" %% "otter-core-json-circe" % Version.Otter)
  // Its tests run scenarios over the fixture event model in `core`'s test sources
  .dependsOn(core % "compile->compile;test->test")

/** The Store runner
  *
  * Its test sources hold the conformance suite every backend is held to. It lives here rather than in `store`'s,
  * because its scenarios run through the Store runner, and `store` test -> `scenario-store` -> `store` is a cycle.
  */
lazy val scenarioStore = module(identifier = Some("scenario-store"))
  // The conformance suite runs on `zio-test` over `Task`, and scenarios over the fixture event model in `core`
  .settings(libraryDependencies += "dev.zio" %% "zio-interop-cats" % Version.ZioInteropCats % Test)
  .dependsOn(scenario % "compile->compile;test->test", store)

/** Runs scenarios on either runner as zio-test assertions, the Store runner on `Task` through `zio-interop-cats` */
lazy val scenarioZioTest = module(identifier = Some("scenario-zio-test"))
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
  // Its scenarios round-trip through JSON text
  .settings(libraryDependencies += "io.circe" %% "circe-parser" % Version.Circe % Test)
  .dependsOn(
    geo,
    geoPostgres,
    storeMemory,
    // The Postgres scenarios run on `store-postgres`'s shared test container
    storePostgres % "compile->compile;test->test",
    scenarioZioTest % Test,
    storePostgresTestkit % Test
  )

// One CI job per platform. `testFull` because `test` in sbt 2 is testQuick and would report most of this as nothing to
// run. The JVM-only modules cannot be among `modules` -- that list is read at both platforms -- and are appended to the
// one alias that can run them.
addCommandAlias("testJVM", (modules.map(_.jvm.id) ++ jvmModules.map(_.jvm.id)).map(_ + "/testFull").mkString("; "))
addCommandAlias("testJS", modules.map(_.js.id + "/testFull").mkString("; "))
