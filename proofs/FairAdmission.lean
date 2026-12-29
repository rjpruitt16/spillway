-- Copyright 2026 Rahmi Pruitt
-- SPDX-License-Identifier: Apache-2.0

namespace FairAdmission

/-- Counts precede the incoming job. Allow any outcome of the pressure draw
    so the hard limit holds independently of the probabilistic policy. -/
def admit (pending total active budget : Nat) (passesDraw : Bool) : Bool :=
  let queues := max active 1
  if budget = 0 then true
  else if total + 1 > budget then
    decide (queues > 1 ∧ (pending + 1) * queues ≤ budget ∧
      4 * (total + 1) ≤ 5 * budget)
  else if queues = 1 then true
  else if (pending + 1) * queues ≤ budget then true
  else passesDraw

variable {pending total active budget : Nat} {draw : Bool}

theorem disabled : admit pending total active 0 draw = true := by
  simp [admit]

theorem singleQueue (one : active ≤ 1) (fits : total + 1 ≤ budget) :
    admit pending total active budget draw = true := by
  simp [admit, Nat.max_eq_right one, Nat.not_lt.mpr fits]

theorem underShare (fits : total + 1 ≤ budget)
    (share : pending + 1 ≤ budget / max active 1) :
    admit pending total active budget draw = true := by
  rw [Nat.le_div_iff_mul_le (by omega : 0 < max active 1)] at share
  simp [admit, share, Nat.not_lt.mpr fits]

theorem ceiling (enabled : 0 < budget)
    (accepted : admit pending total active budget draw = true) :
    total + 1 ≤ budget + budget / 4 := by
  simp only [admit, if_neg (Nat.ne_of_gt enabled)] at accepted
  split at accepted
  · simp only [decide_eq_true_eq] at accepted
    omega
  · omega

/-- Above budget, characterize both inclusive boundaries using rounded-down
    capacities instead of the multiplications used by the implementation. -/
theorem overBudget (enabled : 0 < budget) (over : budget < total + 1) :
    admit pending total active budget draw = true ↔
      1 < active ∧ pending + 1 ≤ budget / active ∧
      total + 1 ≤ budget + budget / 4 := by
  simp only [admit, if_neg (Nat.ne_of_gt enabled), if_pos over, decide_eq_true_eq]
  by_cases many : 1 < active
  · rw [Nat.max_eq_left (by omega : 1 ≤ active), Nat.le_div_iff_mul_le (by omega : 0 < active)]
    omega
  · omega

end FairAdmission
