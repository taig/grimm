# PROTOTYPE, throwaway: compile time of a model in each design

Never merged. It answers one question: how much of the compile time of `scenario-store`'s tests comes from how read
models and their lookups are typed, and would declaring them nominally remove it?

Neither of the prototype skill's branches fits a compile-time question, so this is a measurement: four variants compile
the same workload, generated from `Agreement` (scenario-store's tests) as of main `5a020fc`: its five read models with
32 lookups and its 42 lookup calls (`answers`, `pagedAnswers`, `past`).

| Variant       | Read models                                    | Proof that a lookup belongs to the model          |
|---------------|------------------------------------------------|---------------------------------------------------|
| `real`        | today's builder                                | the real `Store` and `Store.Looks`                |
| `builder`     | today's builder                                | a replica store with a copy of `Looks`'s `Has`    |
| `cheap-looks` | today's builder                                | a macro comparing name, state and key             |
| `nominal`     | `object`s whose lookups are `val`s             | the same `Has` match type, over the small types   |

`replica` holds what they share, and isn't measured.

## Run

```sh
modules/prototype-compile-time/run.sh
```

It compiles every variant from an empty cache with the compiler's profiler and prints the summary.

## Result

On an M-series Mac, one run each (CI runners are about 2.5 times slower):

```
variant         typer   proofs  count  per proof   slowest definitions
real           107.8s    38.1s     42      906ms   answers 38.3s, lookups 38.3s, pagedAnswers 32.8s, past 24.2s
builder        110.8s    39.5s     42      939ms   answers 42.1s, lookups 42.1s, pagedAnswers 32.6s, past 24.5s
cheap-looks     79.8s    16.9s     42      403ms   answers 28.1s, lookups 28.1s, pagedAnswers 23.8s, past 18.1s
nominal          0.4s     0.0s     42        0ms   instant 0.1s, labels 0.0s, slot 0.0s, answers 0.0s
```

- `builder` takes what `real` takes, so the replica store is faithful.
- Declaring the read models is cheap in every variant (`Labelled` 0.01 s): the cost is at each use.
- A cheaper proof alone saves 28%. Even the macro, which only widens the model's type and compares three type
  arguments per read model, takes 0.4 s per call: the builder's types are expensive to touch at all.
- Nominal read models type check the same workload about 270 times faster, with the same proof.
- Planted errors still fail in `nominal`: an argument of the wrong type, and a lookup of a read model the model doesn't
  hold.

## Verdict

The compile time comes from the types the builder accumulates, not from the proof. Declare read models nominally, and
keep the proof as it is.

## What `nominal` leaves out

- The model is a bare tuple of read models, without `EventModel`'s events, commands and declaration checks. Declaring
  the model costs nothing measurable in the builder variants either.
- Distinct lookup names are unchecked; the design checks them once where the model is declared.
- A lookup's type doesn't carry its name.
