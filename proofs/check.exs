Code.require_file("../lib/spillway/fair_admission.ex", __DIR__)

count =
  IO.stream(:stdio, :line)
  |> Enum.reduce(0, fn line, count ->
    [pending, total, active, budget, expected] = String.split(line)
    args = Enum.map([pending, total, active, budget], &String.to_integer/1)

    for draw <- [0.0, 0.9999999999999999] do
      result = apply(Spillway.FairAdmission, :decide, args ++ [draw])

      unless (expected == "true" and match?({:allowed, _}, result)) or
               (expected == "false" and match?({:rejected, "upstream_queue", _}, result)) do
        raise "Lean expected #{line}but draw #{draw} produced #{inspect(result)}"
      end
    end

    count + 2
  end)

if count == 0, do: raise("no Lean cases received")
IO.puts("#{count} Elixir decisions matched Lean")
