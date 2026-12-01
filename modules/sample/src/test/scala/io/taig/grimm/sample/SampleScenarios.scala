package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario

/** Every scenario of the sample. */
object SampleScenarios:
  val commands: List[Scenario.Command] =
    RegistrationScenarios.commands ++ UserScenarios.commands ++ AdministratorScenarios.commands ++
      ConferenceScenarios.commands ++ VoucherScenarios.commands ++ ScheduleScenarios.commands ++
      SessionScenarios.commands ++ AbstractScenarios.commands

  val decodes: List[Scenario.Decode] = RegistrationScenarios.decodes ++ SessionScenarios.decodes

  /** What the Pure runner can run: everything but the reads. */
  val pure: List[Scenario.Command | Scenario.Decode] = commands ++ decodes

  /** What only the Store runner can run. */
  val reads: List[Scenario.Read] = AgendaScenarios.reads ++ DirectoryScenarios.reads ++ ScheduleScenarios.reads

  /** What the Store runner can run: everything but the decodes. */
  val store: List[Scenario.Command | Scenario.Read] = commands ++ reads

  val all: List[Scenario] = pure ++ reads
