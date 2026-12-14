defmodule SuperWorker.Supervisor.ErrorContractsRegressionTest do
  # Regression tests for improve-error-handling-and-tests (supervisor findings).
  use ExUnit.Case, async: false

  alias SuperWorker.Supervisor, as: Sup
  alias SuperWorker.Supervisor.{ApiHelper, Chain, Db, Worker}
  alias SuperWorker.Supervisor.Chain.Config

  @moduletag :capture_log

  setup do
    sup_id = :"sup_err_contracts_#{System.unique_integer([:positive])}"
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)

    on_exit(fn ->
      if Sup.running?(sup_id), do: Sup.stop(sup_id)
    end)

    %{sup_id: sup_id}
  end

  defp chain_table(chain) do
    table = Db.init(:"err_contracts_#{System.unique_integer([:positive])}")
    :ok = Db.put_chain(table, %{chain | table: table})
    %{chain | table: table}
  end

  describe "group validation defaults" do
    test "add_group with only an id uses the default strategy instead of raising", %{
      sup_id: sup_id
    } do
      assert {:ok, :g_only} = Sup.add_group(sup_id, id: :g_only)
    end
  end

  describe "missing supervisor introspection" do
    test "list_* and supervisor_info return :supervisor_not_found" do
      missing = :"no_such_#{System.unique_integer([:positive])}"
      assert {:error, :supervisor_not_found} = Sup.list_groups(missing, 200)
      assert {:error, :supervisor_not_found} = Sup.list_chains(missing, 200)
      assert {:error, :supervisor_not_found} = Sup.list_standalone_workers(missing, 200)
      assert {:error, :supervisor_not_found} = Sup.supervisor_info(missing, 200)
    end
  end

  describe "missing group/chain removals use their family atoms" do
    test "remove_group on a missing group", %{sup_id: sup_id} do
      assert {:error, :group_not_found} = Sup.remove_group(sup_id, :no_group)
    end

    test "remove_group_worker on a missing group", %{sup_id: sup_id} do
      assert {:error, :group_not_found} = Sup.remove_group_worker(sup_id, :no_group, :w1)
    end

    test "broadcast to a missing group", %{sup_id: sup_id} do
      assert {:error, :group_not_found} = Sup.broadcast_to_group(sup_id, :no_group, :hi)
    end

    test "remove_chain on a missing chain", %{sup_id: sup_id} do
      assert {:error, :chain_not_found} = Sup.remove_chain(sup_id, :no_chain)
    end

    test "remove_chain_worker on a missing chain", %{sup_id: sup_id} do
      assert {:error, :chain_not_found} = Sup.remove_chain_worker(sup_id, :no_chain, :n1)
    end

    test "get_pid_chain_worker on a missing chain", %{sup_id: sup_id} do
      assert {:error, :worker_not_found} = Sup.get_pid_chain_worker(sup_id, :no_chain, :n1)
    end

    test "send_to_chain on a missing chain", %{sup_id: sup_id} do
      assert {:error, :chain_not_found} = Sup.send_to_chain(sup_id, :no_chain, :hi)
    end
  end

  describe "duplicate creation uses per-resource atoms" do
    test "duplicate group", %{sup_id: sup_id} do
      assert {:ok, :g1} = Sup.add_group(sup_id, id: :g1, restart_strategy: :one_for_one)

      assert {:error, :group_already_exists} =
               Sup.add_group(sup_id, id: :g1, restart_strategy: :one_for_one)
    end

    test "duplicate chain", %{sup_id: sup_id} do
      assert {:ok, :c1} = Sup.add_chain(sup_id, id: :c1)
      assert {:error, :chain_already_exists} = Sup.add_chain(sup_id, id: :c1)
    end

    test "duplicate chain worker", %{sup_id: sup_id} do
      assert {:ok, :c_dup} = Sup.add_chain(sup_id, id: :c_dup)
      assert {:ok, :n1} = Sup.add_chain_worker(sup_id, :c_dup, fn v -> {:next, v} end, id: :n1)

      assert {:error, :worker_already_exists} =
               Sup.add_chain_worker(sup_id, :c_dup, fn v -> {:next, v} end, id: :n1)
    end
  end

  describe "chain options validation shape" do
    test "invalid fields use {:invalid_options, _}" do
      assert {:error, {:invalid_options, {:invalid_restart_strategy, :bogus}}} =
               Config.new(id: :c, restart_strategy: :bogus)

      assert {:error, {:invalid_options, {:invalid_send_type, :bogus}}} =
               Config.new(id: :c, send_type: :bogus)

      assert {:error, {:invalid_options, {:invalid_callback, _}}} =
               Config.new(id: :c, finished_callback: :not_a_callback)

      assert {:error, {:invalid_options, {:invalid_queue_length, 0}}} =
               Config.new(id: :c, queue_length: 0)
    end
  end

  describe "chain struct-level reads/kill" do
    test "get_worker and kill_worker on a missing id return :worker_not_found" do
      chain = chain_table(%Chain{id: :c_missing})
      assert {:error, :worker_not_found} = Chain.get_worker(chain, :nope)
      assert {:error, :worker_not_found} = Chain.kill_worker(chain, :nope)
    end
  end

  describe "api timeout shape" do
    test "api_receiver timeout is the standardized :timeout" do
      assert {:error, :timeout} = ApiHelper.api_receiver(make_ref(), 50)
    end
  end

  describe "worker config validation shape" do
    test "invalid worker option uses {:invalid_options, _}" do
      assert {:error, {:invalid_options, _}} =
               Worker.from_config(type: :standalone, id: :w, name: "not_an_atom")
    end
  end
end
