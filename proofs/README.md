# Fair admission

[FairAdmission.lean](FairAdmission.lean) models one call to
[Spillway.FairAdmission.decide/5](../lib/spillway/fair_admission.ex).
Inputs are nonnegative counts before the new job. Both implementations
count the incoming job and treat zero active queues as one.

Lean checks five properties.

* A zero budget disables this limit.
* A single queue can use the whole budget.
* Within budget, a queue at or below its fair share always enters.
* For any positive budget, admission implies that the projected total is
  at most the budget plus one quarter of it, rounded down.
* Above a positive budget, admission holds exactly when there are multiple
  queues, the projected queue fits its rounded-down share, and the projected
  total fits that ceiling.

The model allows either outcome of the probabilistic decision for over-share queues within budget.
It proves no distributional guarantee and makes no claim about concurrent
reservations or the accuracy of the supplied counts.

## Run locally

Install [Elan](https://github.com/leanprover/elan) and Elixir, then run
these commands from this directory in Bash.

```bash
set -o pipefail
lake build
lake env lean --run Cases.lean | elixir check.exs
```

The build checks the model. The second command compares the real Elixir
function with Lean on a finite set of boundary cases, including budgets
above the exact integer range of binary64. It checks both ends of the
random draw range wherever the model gives the same answer for either
draw outcome. This catches implementation drift but cannot prove that the
Elixir function matches the model for every input.
