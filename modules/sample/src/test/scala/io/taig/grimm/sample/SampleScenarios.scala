package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario

/** Every scenario of the sample. */
object SampleScenarios:
  val commands: List[Scenario.Command] =
    RegistrationScenarios.commands ++ UserScenarios.commands ++ AdministratorScenarios.commands ++
      ConferenceScenarios.commands ++ VoucherScenarios.commands

  val all: List[Scenario] = commands ++ RegistrationScenarios.decodes
