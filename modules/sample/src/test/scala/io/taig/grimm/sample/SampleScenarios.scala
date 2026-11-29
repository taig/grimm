package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario

/** Every scenario of the sample. */
object SampleScenarios:
  val commands: List[Scenario.Command] =
    RegistrationScenarios.commands ++ UserScenarios.commands ++ AdministratorScenarios.commands ++
      ConferenceScenarios.commands ++ VoucherScenarios.commands

  /** What the Pure runner can run: everything but the reads. */
  val pure: List[Scenario.Command | Scenario.Decode] = commands ++ RegistrationScenarios.decodes

  /** What the Store runner can run: everything but the decodes. */
  val store: List[Scenario.Command | Scenario.Read] = commands ++ AgendaScenarios.reads

  val all: List[Scenario] = pure ++ AgendaScenarios.reads
