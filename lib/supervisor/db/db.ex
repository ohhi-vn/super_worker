defmodule SuperWorker.Supervisor.Db do
  @moduledoc false

  alias :ets, as: Ets

  alias SuperWorker.Supervisor.{Chain, Group, Worker}

  require Logger
  require SuperWorker.Log

  def init(sup_name) when is_atom(sup_name) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Db, creating table for supervisor #{inspect(sup_name)}"
    end)

    table =
      Ets.new(sup_name, [
        :set,
        :public,
        #   :named_table,
        {:write_concurrency, true},
        {:read_concurrency, true}
      ])

    SuperWorker.Log.debug(fn ->
      "SuperWorker, Db, created table for supervisor #{inspect(sup_name)}"
    end)

    init_worker_index(sup_name, table)

    table
  end

  def put_worker(table, ref, worker_id, parent, pid) do
    # Remove the old ref-row that belongs to this logical worker. The
    # secondary index ({worker_id, parent} -> ref) makes this O(1); the
    # scan is only a fallback for tables without an index or a stale one.
    delete_stale_worker_row(table, ref, worker_id, parent)

    # Now insert the single authoritative row.
    Ets.insert(table, {{:ref, ref}, worker_id, parent, pid})
    index_put(table, worker_id, parent, ref)
  end

  @doc """
  Inserts the ref row of a worker that has no ref row yet (a new add). Unlike
  `put_worker/5` it does not scan the table for stale rows, so adding N workers
  costs O(N) in total.
  """
  def put_new_worker(table, ref, worker_id, parent, pid) do
    Ets.insert(table, {{:ref, ref}, worker_id, parent, pid})
    index_put(table, worker_id, parent, ref)
    :ok
  end

  def get_worker(table, ref) do
    with {:ok, {_, worker_id, parent, pid}} <- lookup(table, {:ref, ref}) do
      {:ok, {worker_id, parent, pid}}
    end
  end

  def get_worker_by_id(table, worker_id, parent) do
    # Fast path: the secondary index resolves {worker_id, parent} -> ref in
    # O(1), then a single by-ref lookup. Anything anomalous (missing index
    # entry, missing/mismatched row, dead pid) falls back to the scan below,
    # which preserves the historical stale-row cleanup semantics.
    case indexed_worker(table, worker_id, parent) do
      {:ok, {ref, pid}} -> {:ok, {ref, pid}}
      :fallback -> get_worker_by_id_scan(table, worker_id, parent)
    end
  end

  defp get_worker_by_id_scan(table, worker_id, parent) do
    # Using match_object to find entries matching worker_id and parent
    case Ets.match_object(table, {{:ref, :_}, worker_id, parent, :_}) do
      # Happy path – exactly one entry.
      [{{_, ref}, _, _, pid}] ->
        index_put(table, worker_id, parent, ref)
        {:ok, {ref, pid}}

      # No entry found.
      [] ->
        index_delete(table, worker_id, parent)
        {:error, :not_found}

      # Multiple stale entries exist (left behind by an incomplete restart cycle).
      # Keep the entry whose pid is still alive; purge the rest.
      # If none are alive, purge all and return :not_found.
      entries ->
        Logger.warning(
          "SuperWorker, Db, get_worker_by_id found #{length(entries)} entries " <>
            "for worker #{inspect(worker_id)}, parent #{inspect(parent)}. " <>
            "Cleaning up stale entries."
        )

        {alive, dead} =
          Enum.split_with(entries, fn {{_, _ref}, _, _, pid} -> Process.alive?(pid) end)

        # Purge every stale / duplicate ref row.
        Enum.each(dead, fn {{_, ref}, _, _, _} -> Ets.delete(table, {:ref, ref}) end)

        case alive do
          # Exactly one alive pid — also drop any extra alive duplicates to be safe.
          [{{_, ref}, _, _, pid} | extras] ->
            cleanup_duplicate_workers(table, worker_id, extras)
            index_put(table, worker_id, parent, ref)
            {:ok, {ref, pid}}

          [] ->
            index_delete(table, worker_id, parent)
            {:error, :not_found}
        end
    end
  end

  defp cleanup_duplicate_workers(_table, _worker_id, []), do: :ok

  defp cleanup_duplicate_workers(table, worker_id, extras) do
    Logger.warning(
      "SuperWorker, Db, found duplicate alive entries for worker #{inspect(worker_id)}, cleaning up"
    )

    Enum.each(extras, fn {{_, ref}, _, _, _} -> Ets.delete(table, {:ref, ref}) end)
  end

  def delete_worker(table, ref) do
    case Ets.lookup(table, {:ref, ref}) do
      [{{:ref, ^ref}, worker_id, parent, _pid}] ->
        Ets.delete(table, {:ref, ref})

        case index_lookup(table, worker_id, parent) do
          ^ref -> index_delete(table, worker_id, parent)
          _other -> :ok
        end

      _other ->
        Ets.delete(table, {:ref, ref})
    end

    true
  end

  def delete_worker_by_id(table, worker_id, parent) do
    with {:ok, {ref, _}} <- get_worker_by_id(table, worker_id, parent) do
      delete_worker(table, ref)
    end
  end

  def get_worker_pids_by_parent(table, parent) do
    # Pid/id-only select: avoids materializing full Worker structs and
    # copying whole ref tuples into the caller.
    match_spec = [{{{:ref, :_}, :"$1", parent, :"$3"}, [], [{{:"$1", :"$3"}}]}]

    {:ok, Ets.select(table, match_spec)}
  end

  def get_workers_by_parent(table, parent) do
    match_spec = [{{{:ref, :_}, :"$1", parent, :"$3"}, [], [{{:"$1", :"$3"}}]}]

    result =
      Ets.select(table, match_spec)
      # Remove duplicates efficiently
      |> :lists.usort()

    {:ok, result}
  end

  def get_worker_info_by_ref(table, ref) do
    with {:ok, {worker_id, parent, _pid}} <- get_worker(table, ref) do
      get_worker_info(table, worker_id, parent)
    end
  end

  def put_worker_info(table, worker_info = %Worker{}) do
    key = {:worker, worker_info.id, {worker_info.type, worker_info.parent}}

    # Use insert (upsert) instead of insert_new to handle restart scenarios
    # where worker info may already exist from a previous lifecycle.
    Ets.insert(table, {key, worker_info})
  end

  def get_worker_info(table, worker_id, parent) do
    with {:ok, {_, worker_info}} <- lookup(table, {:worker, worker_id, parent}) do
      {:ok, worker_info}
    end
  end

  def delete_worker_info(table, worker_id, parent) do
    Ets.delete(table, {:worker, worker_id, parent})
  end

  def get_worker_infos_by_parent(table, {type, parent_value}) do
    # The ETS table stores: {{:worker, worker_id, {type, parent_value}}, worker_info}
    # Filter inside ETS with a match spec instead of scanning the whole
    # table into the caller process.
    match_spec = [
      {{{:worker, :_, {:"$1", :"$2"}}, :"$3"},
       [
         {:"=:=", :"$1", {:const, type}},
         {:"=:=", :"$2", {:const, parent_value}}
       ], [:"$3"]}
    ]

    {:ok, Ets.select(table, match_spec)}
  end

  def count_workers_by_parent(table, {type, parent_value}) do
    # Count-only query: never materializes Worker structs into the caller.
    match_spec = [{{{:worker, :_, {type, parent_value}}, :_}, [], [true]}]

    {:ok, Ets.select_count(table, match_spec)}
  end

  def get_all_standalone_worker_infos(table) do
    result =
      Ets.match_object(table, {{:worker, :_, {:standalone, nil}}, :_})
      |> Enum.map(fn {_, worker} -> worker end)

    {:ok, result}
  end

  def get_all_workers(table) do
    result =
      Ets.match_object(table, {{:worker, :_, :_}, :_})
      |> Enum.map(fn {_, worker_info} -> worker_info end)

    {:ok, result}
  end

  def put_group(table, group = %Group{}) do
    key = {:group, group.id}

    if Ets.insert_new(table, {key, group}) do
      :ok
    else
      Logger.warning("SuperWorker, Db, group #{inspect(group.id)} already exists in table")
      {:error, :already_exists}
    end
  end

  def delete_group(table, group_id) do
    Ets.delete(table, {:group, group_id})
  end

  def get_group(table, group_id) do
    with {:ok, {_, group}} <- lookup(table, {:group, group_id}) do
      {:ok, group}
    end
  end

  def get_all_groups(table) do
    groups =
      Ets.match_object(table, {{:group, :_}, :_})
      |> Enum.map(fn {_, group} -> group end)

    {:ok, groups}
  end

  # Routing: {:chain_order, chain_id, order} -> [{worker_id, pid}] holds every
  # replica of the node at `order`. Orders are kept contiguous 1..n by the
  # chain module; `{:chain_nodes, chain_id}` holds n.

  @doc "Adds or replaces (by worker_id) one replica in the node's routing row."
  def put_chain_order(table, worker_id, chain_id, order, pid) do
    key = {:chain_order, chain_id, order}

    replicas =
      case Ets.lookup(table, key) do
        [{^key, existing}] -> Enum.reject(existing, fn {id, _} -> id == worker_id end)
        [] -> []
      end

    Ets.insert(table, {key, [{worker_id, pid} | replicas]})
    :ok
  end

  @doc "Returns every replica `[{worker_id, pid}]` routed for the node at `order`."
  def get_chain_order(table, chain_id, order) do
    with {:ok, {_, replicas}} <- lookup(table, {:chain_order, chain_id, order}) do
      {:ok, replicas}
    end
  end

  @doc """
  Removes one replica from the node's routing row. Returns `:last` when that
  was the final replica (the row is deleted), `:more` when others remain, or
  `:not_found` when the replica was not routed.
  """
  def delete_chain_replica(table, chain_id, order, worker_id) do
    key = {:chain_order, chain_id, order}

    case Ets.lookup(table, key) do
      [{^key, replicas}] ->
        case Enum.reject(replicas, fn {id, _} -> id == worker_id end) do
          [] ->
            Ets.delete(table, key)
            :last

          remaining ->
            Ets.insert(table, {key, remaining})
            :more
        end

      [] ->
        :not_found
    end
  end

  @doc "Moves a node's routing row from `from` to `to` (used to close order gaps)."
  def move_chain_order(table, chain_id, from, to) do
    with {:ok, replicas} <- get_chain_order(table, chain_id, from) do
      Ets.delete(table, {:chain_order, chain_id, from})
      Ets.insert(table, {{:chain_order, chain_id, to}, replicas})
      :ok
    end
  end

  def delete_chain_order(table, chain_id, order) do
    Ets.delete(table, {:chain_order, chain_id, order})
  end

  @doc "Atomically allocates the next node order (count + 1) for a chain."
  def next_chain_order(table, chain_id) do
    Ets.update_counter(table, {:chain_nodes, chain_id}, {2, 1}, {{:chain_nodes, chain_id}, 0})
  end

  @doc "Releases the last allocated node order (decrements the node count)."
  def release_chain_order(table, chain_id) do
    Ets.update_counter(table, {:chain_nodes, chain_id}, {2, -1}, {{:chain_nodes, chain_id}, 0})
  end

  @doc "Number of nodes currently allocated in the chain."
  def get_chain_node_count(table, chain_id) do
    case Ets.lookup(table, {:chain_nodes, chain_id}) do
      [{_, count}] -> count
      [] -> 0
    end
  end

  @doc """
  Returns the round-robin replica index in `0..n-1` for a node, advancing
  the shared per-node counter atomically.
  """
  def next_round_robin(table, chain_id, order, n) when n > 0 do
    key = {:chain_rr, chain_id, order}
    count = Ets.update_counter(table, key, {2, 1}, {key, 0})
    rem(count - 1, n)
  end

  def put_chain(table, chain = %Chain{}) do
    key = {:chain, chain.id}

    if Ets.insert_new(table, {key, chain}) do
      :ok
    else
      Logger.warning("SuperWorker, Db, chain #{inspect(chain.id)} already exists in table")
      {:error, :already_exists}
    end
  end

  def get_chain(table, chain_id) do
    with {:ok, {_, chain}} <- lookup(table, {:chain, chain_id}) do
      {:ok, chain}
    end
  end

  def get_all_chains(table) do
    chains =
      Ets.match_object(table, {{:chain, :_}, :_})
      |> Enum.map(fn {_, chain} -> chain end)

    {:ok, chains}
  end

  @doc "Deletes a chain row together with all of its routing and counter rows."
  def delete_chain(table, chain_id) do
    Ets.match_delete(table, {{:chain_order, chain_id, :_}, :_})
    Ets.match_delete(table, {{:chain_rr, chain_id, :_}, :_})
    Ets.delete(table, {:chain_nodes, chain_id})
    Ets.delete(table, {:chain, chain_id})
    :ok
  end

  def put_sup_info(table, partition_id, opts) do
    key = {:supervisor, partition_id}

    # Use insert (upsert) to handle supervisor restart scenarios
    Ets.insert(table, {key, opts})
  end

  def get_sup_info(table, partition_id) do
    with {:ok, {_, opts}} <- lookup(table, {:supervisor, partition_id}) do
      {:ok, opts}
    end
  end

  def delete_sup_info(table, partition_id) do
    Ets.delete(table, {:supervisor, partition_id})
  end

  def put_sup_pid(table, partition_id, pid) do
    key = {:supervisor_pid, partition_id}

    # Use insert (upsert) to handle supervisor restart scenarios
    Ets.insert(table, {key, pid})
  end

  def get_sup_pid(table, partition_id) do
    with {:ok, {_, pid}} <- lookup(table, {:supervisor_pid, partition_id}) do
      {:ok, pid}
    end
  end

  def get_all_sup_pids(table) do
    result =
      Ets.match_object(table, {{:supervisor_pid, :_}, :_})
      |> Enum.map(fn {{_, partition_id}, pid} -> {partition_id, pid} end)

    {:ok, result}
  end

  def delete_sup_pid(table, partition_id) do
    Ets.delete(table, {:supervisor_pid, partition_id})
  end

  ## private functions ##

  # --- Secondary worker index -------------------------------------------------
  # {worker_id, parent} -> ref, kept in a sibling ETS table named
  # "<supervisor>_worker_index". The main table holds one pointer row so Db
  # functions (which only receive the main tid) can find the index in O(1).
  # Tables created without Db.init/1 have no pointer row and every helper
  # degrades to the historical scan behaviour.

  defp init_worker_index(sup_name, table) do
    index_name = :"#{sup_name}_worker_index"

    if :ets.whereis(index_name) == :undefined do
      :ets.new(index_name, [
        :named_table,
        :public,
        :set,
        {:write_concurrency, true},
        {:read_concurrency, true}
      ])
    else
      :ets.delete_all_objects(index_name)
    end

    :ets.insert(table, {:super_worker_worker_index, index_name})
    :ok
  end

  defp worker_index(table) do
    case Ets.lookup(table, :super_worker_worker_index) do
      [{:super_worker_worker_index, index_name}] ->
        if :ets.whereis(index_name) == :undefined, do: nil, else: index_name

      _other ->
        nil
    end
  end

  defp index_put(table, worker_id, parent, ref) do
    case worker_index(table) do
      nil -> :ok
      index -> :ets.insert(index, {{worker_id, parent}, ref})
    end
  end

  defp index_delete(table, worker_id, parent) do
    case worker_index(table) do
      nil -> :ok
      index -> :ets.delete(index, {worker_id, parent})
    end
  end

  defp index_lookup(table, worker_id, parent) do
    case worker_index(table) do
      nil ->
        nil

      index ->
        case :ets.lookup(index, {worker_id, parent}) do
          [{_key, ref}] -> ref
          [] -> nil
        end
    end
  end

  defp indexed_worker(table, worker_id, parent) do
    case index_lookup(table, worker_id, parent) do
      nil ->
        :fallback

      ref ->
        case Ets.lookup(table, {:ref, ref}) do
          [{{:ref, ^ref}, ^worker_id, ^parent, pid}] ->
            if Process.alive?(pid), do: {:ok, {ref, pid}}, else: :fallback

          _other ->
            :fallback
        end
    end
  end

  defp delete_stale_worker_row(table, ref, worker_id, parent) do
    case index_lookup(table, worker_id, parent) do
      nil ->
        scan_delete_stale_worker_rows(table, worker_id, parent)

      ^ref ->
        :ok

      old_ref ->
        case Ets.lookup(table, {:ref, old_ref}) do
          [{{:ref, ^old_ref}, ^worker_id, ^parent, _pid}] ->
            Ets.delete(table, {:ref, old_ref})

          _other ->
            scan_delete_stale_worker_rows(table, worker_id, parent)
        end
    end
  end

  defp scan_delete_stale_worker_rows(table, worker_id, parent) do
    stale = Ets.match_object(table, {{:ref, :_}, worker_id, parent, :_})

    Enum.each(stale, fn {{_, old_ref}, _, _, _} ->
      Ets.delete(table, {:ref, old_ref})
    end)
  end

  defp lookup(table, key) do
    case Ets.lookup(table, key) do
      [] ->
        {:error, :not_found}

      [data] ->
        {:ok, data}

      _ ->
        Logger.error("wrong table type for #{inspect(table)}")
        {:error, :wrong_table_type}
    end
  end
end
