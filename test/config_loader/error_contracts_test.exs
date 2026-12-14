defmodule SuperWorker.ConfigLoader.ErrorContractsTest do
  # Regression tests for improve-error-handling-and-tests (config-loader findings).
  use ExUnit.Case, async: false

  alias SuperWorker.ConfigLoader.{Bootstrap, Parser}
  alias SuperWorker.Supervisor, as: Sup

  @moduletag :capture_log

  describe "Parser.parse/1 standardized top-level shape" do
    test "non-list config" do
      assert {:error, {:invalid_options, :invalid_config_format}} = Parser.parse(:bogus)
    end

    test "non-list groups collection preserves the detail" do
      assert {:error, {:invalid_options, {:invalid_groups, "groups must be a list"}}} =
               Parser.parse(groups: :bogus)
    end

    test "invalid group strategy is preserved as detail" do
      assert {:error, {:invalid_options, {:group_parsing_errors, _}}} =
               Parser.parse(groups: [g1: [restart_strategy: :bogus, workers: []]])
    end

    test "worker without fun/mfa is preserved as detail" do
      assert {:error, {:invalid_options, {:worker_parsing_errors, _}}} =
               Parser.parse(workers: [[id: :w1]])
    end
  end

  describe "Bootstrap.start_supervisor/1 standardized shapes" do
    test "missing supervisor id" do
      assert {:error, {:invalid_options, {:missing, :id}}} =
               Bootstrap.start_supervisor(%{options: [], children: []})
    end

    test "invalid config format" do
      assert {:error, {:invalid_options, :invalid_config_format}} =
               Bootstrap.start_supervisor(:bogus)
    end

    test "invalid child is preserved inside the aggregated error and the supervisor is stopped" do
      sup_id = :"boot_err_#{System.unique_integer([:positive])}"

      assert {:error,
              {:children_start_errors, [{:error, {:invalid_options, {:invalid_child, _}}}]}} =
               Bootstrap.start_supervisor(%{
                 options: [id: sup_id, link: false, num_partitions: 1],
                 children: [%{type: :bogus}]
               })

      # Bootstrap stops the partially started supervisor on failure.
      assert eventually_stopped?(sup_id)
    end
  end

  defp eventually_stopped?(sup_id, attempts \\ 30)
  defp eventually_stopped?(_sup_id, 0), do: false

  defp eventually_stopped?(sup_id, attempts) do
    if Sup.running?(sup_id) do
      Process.sleep(50)
      eventually_stopped?(sup_id, attempts - 1)
    else
      true
    end
  end
end
