import FairAdmission

-- Compare only decisions independent of the within-budget random draw.
def main : IO Unit := do
  let budgets : List Nat := List.range 33 ++ [9007199254740995, 2^63 - 1]
  for budget in budgets do
    let ceiling := budget + budget / 4
    for active in [0, 1, 2, 3, 5, 8] do
      let share := budget / max active 1
      for total in [budget - 1, budget, ceiling - 1, ceiling] do
        for pending in [0, share - 1, share, total] do
          if pending > total then continue
          let answer := FairAdmission.admit pending total active budget true
          if answer == FairAdmission.admit pending total active budget false then
            IO.println s!"{pending} {total} {active} {budget} {answer}"
