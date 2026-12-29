# Copyright 2026 Rahmi Pruitt
# SPDX-License-Identifier: Apache-2.0

defmodule Spillway.FairAdmission do
  @moduledoc false

  @default_max_pending_per_upstream 10_000
  @pressure_start 0.70

  def max_pending_per_upstream do
    case Integer.parse(
           System.get_env(
             "SPILLWAY_MAX_PENDING_PER_UPSTREAM",
             Integer.to_string(@default_max_pending_per_upstream)
           )
         ) do
      {value, ""} when value >= 0 -> value
      _ -> @default_max_pending_per_upstream
    end
  end

  def decide(queue_pending, total_pending, active_queues, max_backlog, draw \\ :rand.uniform()) do
    active_queues = max(active_queues, 1)
    projected_queue = queue_pending + 1
    projected_total = total_pending + 1

    snapshot = %{
      active_queues: active_queues,
      upstream_backlog: projected_total,
      queue_backlog: projected_queue,
      max_backlog: max_backlog,
      admission_pressure: 0.0,
      rejection_probability: 0.0
    }

    cond do
      max_backlog <= 0 ->
        {:allowed, snapshot}

      projected_total > max_backlog ->
        if within_grace?(projected_queue, projected_total, active_queues, max_backlog) do
          {:allowed, %{snapshot | admission_pressure: 1.0}}
        else
          {:rejected, "upstream_queue",
           %{snapshot | admission_pressure: 1.0, rejection_probability: 1.0}}
        end

      active_queues == 1 ->
        {:allowed, snapshot}

      true ->
        pressure = pressure(projected_total, max_backlog)
        probability = pressure * excess(projected_queue, active_queues, max_backlog)

        snapshot = %{
          snapshot
          | admission_pressure: pressure,
            rejection_probability: probability
        }

        if probability > 0 and clamp(draw) < probability do
          {:rejected, "queue_fair_share", snapshot}
        else
          {:allowed, snapshot}
        end
    end
  end

  def pressure(backlog, max_backlog) when max_backlog > 0 do
    start = @pressure_start * max_backlog
    clamp((backlog - start) / (max_backlog - start))
  end

  def pressure(_backlog, _max_backlog), do: 0.0

  # Above budget, a small queue may still enter up to the 125% ceiling.
  # Cross-multiply to keep both boundaries exact (proofs/FairAdmission.lean).
  defp within_grace?(queue, total, active, budget) do
    active > 1 and queue * active <= budget and 4 * total <= 5 * budget
  end

  # Only queues above their share participate in the draw. At twice
  # the share the full pressure applies.
  defp excess(queue, active, budget) when queue * active <= budget, do: 0.0

  defp excess(queue, active, budget) do
    fair_share = budget / active
    clamp((queue - fair_share) / fair_share)
  end

  defp clamp(value), do: max(0.0, min(value * 1.0, 1.0))
end
