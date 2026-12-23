# A command reads exactly one decision model

Amended (#25): a command or automation may declare its model inline, `.reads(i => (…))`, which declares a model named after it. The graph keeps one chain.

Amended (#55): a named model is bound as `.reads(Registration)(i => (session = i.session, …))`, no longer `.reads(Registration(i => …))`. With the inline form as a second `.reads`, the compiler types the argument before it chooses between the two, so `Registration(i => …)` never learns the input type its paths select from. Naming the model first picks the alternative, and the bindings are then typed against the input.

Amended by ADR 0034: a decision model reads in one or more steps, and only the first is keyed by its parameters. A command or an automation that declares its model inline adds a step with `.thenReads(state => (…))`, keyed by what the steps before found. One that reads a named model can't, so it still reads exactly one. Inline reads and steps stay projections and holders, and only a named model nests others. Only a command's read steps are guarded: an automation reads all of its own, like the first, at one head and without a condition.

A decision model is a declaration of its own: a named value with typed tag parameters, whose reads are projections and other decision models. A command, and likewise an automation, reads **exactly one** bound decision model, never a loose tuple of projections. We chose this over letting `.reads(…)` mix projections and models freely, which most DCB libraries do by composing projections per command. Mixing would save a declaration for commands whose reads are their own. But "decision model" would then mean two things, the named declaration and whatever a command happens to read, and the event model would have two shapes of read edge from commands. With one model per command, the glossary term is literal, the graph is a single chain (command → decision model → projection or decision model), and the model is the natural unit for a later snapshot or cache.

## Consequences

- A command whose reads no other command shares still declares a named model, usually named after the command.
- Reuse happens at every grain through nesting. `decide` receives the model's state, with an included model's state nested under its entry name.
- The erasure guard and the constraint guard look at the model's query, the OR of every query item it reads transitively.
