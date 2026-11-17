import sbtcrossproject.CrossProject

val Name = "grimm"

def module(identifier: Option[String]): CrossProject =
  CrossProject(identifier.getOrElse("root"), file(identifier.fold(".")("modules/" + _)))(JVMPlatform, JSPlatform)
    .crossType(CrossType.Pure)
    .withoutSuffixFor(JVMPlatform)
    .build()
    .settings(
      Compile / scalacOptions ++= "-Wunused:all" :: Nil,
      name := Name + identifier.fold("")("-" + _)
    )

scalaVersion := Version.Scala

lazy val root = module(identifier = None)
  .enablePlugins(BlowoutYamlPlugin)

lazy val core = module(identifier = Some("core"))
  .settings(
    libraryDependencies ++=
      "dev.zio" %% "zio" % Version.Zio ::
        "dev.zio" %% "zio-test" % Version.Zio % "test" ::
        "dev.zio" %% "zio-test-sbt" % Version.Zio % "test" ::
        Nil
  )
