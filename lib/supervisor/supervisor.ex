defmodule SuperWorker.Supervisor do
  @moduledoc """
  Documentation for `SuperWorker.Supervisor`.
  This module is new model supervisor.
  Better support for modern applications.
  That is an all-in-one supervisor for Elixir application.
  Easy to identify the worker for directly communicating with it.

  New supervisor supports the following features:
  - Group processes
  - Chain processes
  - Standalone processes

  ## Group processes
  Group processes are a set of processes that are started together.
  If one of the processes is crashed, depending on the restart strategy of group,
  only that process or all the processes will be restarted.
  Each group has a separated restart strategy.

  ## Chain processes
  Chain processes are a set of processes that support for chain processing.
  Each process in a chain has order to process data.
  The output of the previous process is passed to the next process.

  ## Standalone processes
  Standalone processes are independent processes that are started separately.
  Each process has its own restart strategy.

  All type of processes can be started in parallel & can be stopped individually or in a group.

  The restart strategy only works when the process is crashed, for normal exit, shutdown, or terminated it will be ignored.

  ## Fault tolerance

  Workers are spread over one or more partitions. Each partition is a plain
  process monitored by the supervisor master:

  - a crashing **worker** is restarted by its partition according to the
    restart strategy of its parent (standalone/group/chain) — one bad worker
    never affects workers on other partitions;
  - a crashing **partition** is detected via a monitor and restarted
    individually; the rest of the supervisor keeps serving requests;
  - partitions monitor the master, so nothing survives the supervisor itself;
  - link semantics with the process that started the supervisor are standard:
    an abnormal exit of that process stops the supervisor, a `:normal` exit
    does not.

  ## Introspection

  Running supervisors can be discovered and inspected at runtime:

      Sup.running_supervisors()               # [{sup_id, pid}]
      Sup.supervisor_info(:sup1)              # partitions health + counts
      Sup.list_groups(:sup1)                  # groups with strategies & ids
      Sup.list_chains(:sup1)                  # chains with config & ids
      Sup.list_standalone_workers(:sup1)

  ## Utilities

  The library also ships small focused helpers:

  - `SuperWorker.CircuitBreaker` — protect external calls with a
    closed/open/half-open circuit (the protected function runs in the caller,
    never inside the breaker process);
  - `SuperWorker.TermStorage` — thin `:persistent_term` wrapper for rarely
    changing node-wide data;
  - `SuperWorker.Supervisor.Utils.safe_call/1,3` — invoke user functions
    without letting exceptions escape (`{:ok, result}` /
    `{:error, {kind, reason}}`).

  ## Group error contract

  Group APIs return only these error reasons:

  - `:worker_not_found` - the worker id is unknown, or its process is dead
    (send, kill, restart, remove, get pid);
  - `:worker_already_exists` - a worker with that id is already in the group;
  - `:group_not_found` - the group id is unknown;
  - `{:error, {:spawn_failed, cause}}` - the worker could not be started;
    the cause is kept for logs, and no worker rows are left behind;
  - `{:error, {:invalid_options, detail}}` - group options are invalid
    (missing `id`, unknown restart strategy).

  `broadcast_to_group/4` returns `{:error, [{:error, pid, reason}]}` when one
  or more members cannot receive the message.

  ## Standalone error contract

  Standalone APIs return only these error reasons:

  - `{:error, {:spawn_failed, cause}}` - the worker could not be started; the
    cause is kept for logs, and no worker info or ref row is left behind;
  - `{:error, :worker_not_found}` - the worker id is unknown, already removed,
    or stopped (send, get pid, remove);
  - `{:error, :worker_already_exists}` - a worker with that id already exists;
  - `{:error, {:invalid_options, detail}}` - worker options are invalid
    (unknown type, invalid restart strategy, non-positive restart intensity);
  - `{:error, :supervisor_not_found}` - the supervisor id is not running.

  ## Chain error contract

  Chain APIs return only these error reasons:

  - `{:error, :worker_not_found}` - the worker id is unknown in the chain
    (get worker, kill, remove, restart, get pid);
  - `{:error, :worker_already_exists}` - a worker with that id is already in
    the chain;
  - `{:error, :chain_not_found}` - the chain id is unknown (send, count,
    remove chain/worker);
  - `{:error, :chain_already_exists}` - a chain with that id already exists;
  - `{:error, {:invalid_options, detail}}` - chain options are invalid
    (invalid restart strategy, send type, finished callback, queue length).

  Request/response waits that exceed their timeout return
  `{:error, :timeout}`; operations on a supervisor that is not running
  return `{:error, :supervisor_not_found}` (except `stop/3`, which returns
  `{:error, :not_running}`).

  Restart intensity is configurable per worker through `:max_restarts`
  (default 10), `:max_seconds` (default 10), and `:auto_restart_time`
  (default `nil`). A `:permanent`/`:transient` worker that crashes past the
  ceiling within the window stops being restarted; when `:auto_restart_time`
  is set, a cooldown timer resumes restarts (unless the worker was removed).
  The ceiling is enforced per worker for standalone, group and chain
  workers (budgets are keyed by `{parent, worker_id}`).

  Graceful shutdown: removal APIs accept trailing `shutdown: :graceful`
  and `grace: ms` options (see `remove_group_worker/5`), and
  `stop(sup, :normal)` terminates every owned worker gracefully.
  GenServer workers run `terminate/2`; fun/MFA workers receive
  `{:super_worker_shutdown, ref}` and may exit in response, otherwise
  bounded `:shutdown` exit and `:kill` escalation guarantees termination.

  Lifecycle events: partitions emit `:telemetry` events
  `[:super_worker, :supervisor, event]` (`:worker_crashed`,
  `:worker_restarted`, `:restart_intensity_exhausted`, `:worker_added`,
  `:worker_removed`, `:worker_replaced`, `:group_resized`,
  `:chain_scaled`, `:group_removed`, `:chain_removed`) and send
  `{:super_worker_event, event, metadata}` to every `report_to` target
  (pid, `{registered_name, pid}`, or registered name; dead targets are
  skipped). Metadata carries `:supervisor`, `:parent`, `:worker_id`.

  ## Examples
  ```elixir
  # Start a supervisor with 2 partitions & 2 groups:
  alias SuperWorker.Supervisor, as: Sup

  # Config for supervisor
  opts = [id: :sup1, num_partitions: 2, link: false]

  # Start supervisor
  Sup.start_with_config(opts)

  # Add group in runtime, you also can add group in config.
  Sup.add_group(:sup1, [id: :group1, restart_strategy: :one_for_all])
  Sup.add_group_worker(:sup1, :group1, {Dev, :task, [15]}, [id: :g1_1])

  Sup.add_group(:sup1, [id: :group2, restart_strategy: :one_for_one])
  Sup.add_group_worker(:sup1, :group2, fn ->
    receive do
      {:ping, ref, from} ->
        send(from, {:pong, ref})
      msg ->
        :ok
    end
  end, [id: :g2_2])

  ref = make_ref()
  Sup.send_to_group_worker(:sup1, :group2, :g2_2, {:ping, ref, self()})

  receive do
    {:pong, ^ref} ->
      :ok
  end
  ```

  Supervisor can add directly to other supervisor or
  by add config to config file or self start with start/start_link/start_with_config function.
  """

  use GenServer, restart: :permanent, shutdown: 5_000

  defstruct [
    # id of supervisor.
    :id,
    # number of partitions, default is number of online schedulers
    :num_partitions,
    # link the supervisor to the caller
    link: true,
    # list of pids / {registered_name, pid} targets receiving
    # {:super_worker_event, event, metadata} lifecycle messages.
    report_to: [],
    # pid of the supervisor master process, used by partitions.
    # for internal use only.
    master_pid: nil,
    # partition state fields, for internal use only.
    master: nil,
    master_monitor: nil,
    linked_pids: nil,
    # for internal use only.
    partitions: %{},
    # storage data for supervisor, workers/groups/chains, for internal use only.
    table: nil,
    # per-worker restart timestamps kept by a partition, for internal use only.
    restarts: %{},
    # per-chain-node last auto-scale timestamps kept by a partition.
    auto_scale_last: %{}
  ]

  @type t :: %__MODULE__{
          id: atom(),
          num_partitions: pos_integer(),
          link: boolean(),
          report_to: [pid() | {atom(), pid()}],
          partitions: %{pos_integer() => pid()},
          table: nil,
          master_pid: nil | pid(),
          master: atom() | nil,
          master_monitor: reference() | nil,
          linked_pids: pid() | nil,
          restarts: %{any() => [integer()]},
          auto_scale_last: %{any() => integer()}
        }

  @default_time 3_000
  # TermStorage key prefix for the running-instance registry.
  @registry_prefix :super_worker_supervisor_registry

  alias __MODULE__

  alias SuperWorker.Supervisor.{
    ApiHelper,
    Chain,
    Db,
    Group,
    Message,
    Partition,
    Termination,
    Utils,
    Validator,
    Worker
  }

  alias SuperWorker.ConfigLoader.Parser
  alias SuperWorker.TermStorage

  require Logger
  require SuperWorker.Log

  @doc """
  start_link for using supervisor as child in other supervisor or link to current process.
  """
  @spec start_link(t()) :: {:ok, pid} | {:error, any()}
  def start_link(options = %Supervisor{}) do
    if running?(options.id) do
      {:error, {:already_started, options.id}}
    else
      name = options.id || __MODULE__
      GenServer.start_link(__MODULE__, options, name: name)
    end
  end

  @doc """
  Work like `start_link/1` with default options.
  """
  @spec start_link() :: {:ok, pid} | {:error, any()}
  def start_link do
    supervisor = %Supervisor{
      id: __MODULE__,
      num_partitions: Utils.get_default_schedulers()
    }

    start_link(supervisor)
  end

  @doc """
  Start supervisor as independent process (no link process).
  """
  @spec start(t()) :: {:ok, pid} | {:error, any()}
  def start(options = %Supervisor{}) do
    if running?(options.id) do
      {:error, {:already_started, options.id}}
    else
      name = options.id || __MODULE__
      GenServer.start(__MODULE__, options, name: name)
    end
  end

  @doc """
  Start supervisor run as independent process with default options.
  """
  @spec start() :: {:ok, pid} | {:error, any()}
  def start do
    supervisor = %Supervisor{
      id: __MODULE__,
      num_partitions: Utils.get_default_schedulers()
    }

    start(supervisor)
  end

  @doc """
  Start supervisor with configurations (Keyword).
  For run standalone, please set option :link to false.
  For link to other process (not current process), please set link to pid of that process.
  result format: {:ok, pid} or {:error, reason}
  """
  @spec start_with_config(
          id: atom(),
          link: boolean() | pid(),
          num_partitions: integer(),
          report_to: list()
        ) :: {:ok, pid} | {:error, any()}
  def start_with_config(config) when is_list(config) do
    with {:ok, supervisor} <- Validator.validate_and_convert(config),
         false <- running?(supervisor.id) do
      do_start_supervisor(supervisor)
    else
      true ->
        Logger.error(
          "SuperWorker, Supervisor, supervisor has id in #{inspect(config)} is already running."
        )

        {:error, :already_running}

      {:error, _} = error ->
        Logger.error("SuperWorker, Supervisor, Error when starting supervisor: #{inspect(error)}")

        error
    end
  end

  @doc """
  Check if supervisor is running.
  """
  @spec running?(atom()) :: boolean()
  def running?(id) when is_atom(id) do
    match?({:ok, _}, get_pid(id))
  end

  @doc """
  Stop supervisor.

  Shutdown types:
  - `:kill` (default) worker processes are killed with `Process.exit(pid, :kill)`.
  - `:normal` (also `:shutdown`) graceful shutdown: GenServer workers are
    stopped with `GenServer.stop/3` so `terminate/2` runs; fun/MFA workers
    receive a cooperative `{:super_worker_shutdown, ref}` message, then a
    `:shutdown` exit, then `:kill` if still alive. Each phase is bounded
    (1s grace per worker by default inside the partition), so an
    unresponsive worker cannot hang the stop forever.
  - any other type falls back to the `:kill` behaviour above.

  Returns `:ok` when the stop signal was delivered (the supervisor shuts
  down asynchronously shortly after) or `{:error, :not_running}`.
  """
  @spec stop(atom(), shutdown_type :: atom(), timeout :: non_neg_integer()) ::
          {:ok, atom()} | {:error, :not_running}
  def stop(sup_id, shutdown_type \\ :kill, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, stop supervisor: #{inspect(sup_id)},  shutdown type: #{inspect(shutdown_type)}"
    end)

    case running?(sup_id) do
      true -> GenServer.call(sup_id, {:stop_supervisor, shutdown_type}, timeout)
      false -> {:error, :not_running}
    end
  end

  ## Introspection API ##

  @doc """
  Lists all supervisors started through this library on the current node.

  Entries whose process died are filtered out (and cleaned up lazily).

  ## Examples

      iex> Sup.start_with_config(id: :doctest_sup)
      iex> Sup.running_supervisors() |> Enum.any?(fn {id, pid} -> id == :doctest_sup and is_pid(pid) end)
      true

  """
  @spec running_supervisors() :: [{atom(), pid()}]
  def running_supervisors do
    TermStorage.get_all()
    |> Enum.flat_map(fn
      {{@registry_prefix, id}, %{pid: pid} = entry} ->
        if Process.alive?(pid) do
          [{id, pid}]
        else
          # Lazy cleanup of dead instances.
          TermStorage.delete({@registry_prefix, id})
          _ = entry
          []
        end

      _other ->
        []
    end)
    |> Enum.sort()
  end

  @doc """
  Returns an overview of a running supervisor: partition health and counts of
  groups, chains and workers.

  ## Examples

      {:ok,
       %{
         id: :my_sup,
         num_partitions: 4,
         partitions: [%{id: 1, pid: pid, alive?: true, message_queue_len: 0}, ...],
         num_groups: 2,
         num_chains: 1,
         num_standalone_workers: 3,
         total_worker_processes: 9
       }} = Sup.supervisor_info(:my_sup)

  """
  @spec supervisor_info(atom(), non_neg_integer()) :: {:ok, map()} | {:error, term()}
  def supervisor_info(sup_id, timeout \\ @default_time) when is_atom(sup_id) do
    call_master(sup_id, :supervisor_info, timeout)
  end

  @doc """
  Lists the groups of a supervisor with their restart strategies and worker ids.

  ## Examples

      Sup.add_group(:sup1, id: :group1, restart_strategy: :one_for_all)
      {:ok,
       [
         %{id: :group1, restart_strategy: :one_for_all, worker_ids: []}
       ]} = Sup.list_groups(:sup1)
  """
  @spec list_groups(atom(), non_neg_integer()) ::
          {:ok, [%{id: atom(), restart_strategy: atom(), worker_ids: [term()]}]}
          | {:error, term()}
  def list_groups(sup_id, timeout \\ @default_time) when is_atom(sup_id) do
    call_master(sup_id, :list_groups, timeout)
  end

  @doc """
  Lists the chains of a supervisor with their configuration and worker ids.

  ## Examples

      Sup.add_chain(:sup1, id: :chain1)
      {:ok,
       [
         %{
           id: :chain1,
           restart_strategy: :one_for_one,
           send_type: :random,
           queue_length: 50,
           worker_ids: []
         }
       ]} = Sup.list_chains(:sup1)
  """
  @spec list_chains(atom(), non_neg_integer()) ::
          {:ok,
           [
             %{
               id: atom(),
               restart_strategy: atom(),
               send_type: atom(),
               queue_length: pos_integer(),
               worker_ids: [term()]
             }
           ]}
          | {:error, term()}
  def list_chains(sup_id, timeout \\ @default_time) when is_atom(sup_id) do
    call_master(sup_id, :list_chains, timeout)
  end

  @doc """
  Lists the standalone workers of a supervisor.

  ## Examples

      Sup.add_standalone_worker(:sup1, {MyGenServer, []}, id: :sa1)
      {:ok, [%{id: :sa1, name: nil, restart_strategy: :transient}]} =
        Sup.list_standalone_workers(:sup1)
  """
  @spec list_standalone_workers(atom(), non_neg_integer()) ::
          {:ok, [%{id: term(), name: atom() | nil, restart_strategy: atom()}]}
          | {:error, term()}
  def list_standalone_workers(sup_id, timeout \\ @default_time) when is_atom(sup_id) do
    call_master(sup_id, :list_standalone_workers, timeout)
  end

  @doc """
  Get supervisor id in current process (not support for GenServer worker).
  """
  @spec get_my_supervisor() :: atom() | nil
  def get_my_supervisor do
    Process.get({:supervisor, :sup_id})
  end

  ## Standalone worker api ##

  @doc """
  Add a standalone worker process to the supervisor.
  function for start worker can be a function or a {module, function, arguments} or a GenServer.
  Standalone worker is run independently from other workers follow :one_to_one strategy.
  If worker crashes, it will check the restart strategy of worker then act accordingly.

  Returns `{:ok, id}` only when the worker started. If it fails to start, returns
  `{:error, {:spawn_failed, cause}}` and leaves no worker rows behind. Duplicate
  ids return `{:error, :worker_already_exists}`.

  Options:
  - `:restart_strategy` - `:permanent` (default `:transient`), `:transient`, `:temporary`;
  - `:max_restarts` (default 10) and `:max_seconds` (default 10) - restart
    intensity ceiling and window; a crash loop past the ceiling stops restarting;
  - `:auto_restart_time` (ms, default `nil`) - cooldown before restarts resume
    after the ceiling is exceeded.
  """
  @spec add_standalone_worker(
          atom(),
          {module(), atom(), list()} | fun() | module() | {module(), list()},
          list(),
          non_neg_integer()
        ) ::
          {:ok, atom()} | {:error, any()}
  def add_standalone_worker(sup_id, mfa_or_fun, options \\ [], timeout \\ @default_time)

  def add_standalone_worker(sup_id, {m, f, a} = mfa, options, timeout)
      when is_list(options) and is_atom(m) and is_atom(f) and is_list(a) do
    do_add_worker(
      sup_id,
      [fun: mfa, type: :standalone, parent: nil] ++ options,
      timeout
    )
  end

  def add_standalone_worker(sup_id, fun, options, timeout)
      when is_list(options) and is_function(fun, 0) do
    do_add_worker(sup_id, [fun: {:fun, fun}, type: :standalone, parent: nil] ++ options, timeout)
  end

  def add_standalone_worker(sup_id, {:fun, fun} = f, options, timeout)
      when is_list(options) and is_function(fun, 0) do
    do_add_worker(
      sup_id,
      [fun: f, type: :standalone, parent: nil] ++ options,
      timeout
    )
  end

  def add_standalone_worker(sup_id, {genserver_module, _} = f, options, timeout)
      when is_list(options) and is_atom(genserver_module) do
    case convert_gen_server_specs(f, options) do
      {:error, reason} = error ->
        Logger.error(
          "SuperWorker, Supervisor, invalid GenServer worker spec #{inspect(f)}, reason: #{inspect(reason)}"
        )

        error

      options ->
        do_add_worker(
          sup_id,
          [type: :standalone, parent: nil] ++ options,
          timeout
        )
    end
  end

  def add_standalone_worker(sup_id, genserver_module, opts, timeout)
      when is_list(opts) and is_atom(genserver_module) do
    add_standalone_worker(sup_id, {genserver_module, []}, opts, timeout)
  end

  @doc """
  Send data directly to the worker standalone in the supervisor.

  Returns `:ok` when the message was delivered, or
  `{:error, :worker_not_found}` when the worker id is unknown, removed, or stopped.
  """
  @spec send_to_standalone_worker(atom(), any(), any(), non_neg_integer()) ::
          :ok | {:error, term()}
  def send_to_standalone_worker(sup_id, worker_id, data, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, send standalone worker, supervisor: #{inspect(sup_id)},  worker id: #{inspect(worker_id)}"
    end)

    get_partition_and_send(sup_id, :send_to_standalone_worker, {worker_id, data}, timeout)
  end

  @doc """
  Remove standalone worker from supervisor.

  Stops the live process (if any) and deletes both its worker-info and ref rows,
  including a worker that was stopped by restart intensity. Returns `{:ok, id}`,
  or `{:error, :worker_not_found}` when the id is unknown.

  Trailing options (either instead of, or after, the timeout):
  `shutdown: :kill | :graceful` (default `:kill`) and `grace: ms`
  (default 1000) for graceful termination.
  """
  @spec remove_standalone_worker(atom(), any(), non_neg_integer() | keyword(), keyword()) ::
          :ok | {:error, term()}
  def remove_standalone_worker(sup_id, worker_id, timeout_or_opts \\ @default_time, opts \\ []) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, remove standalone worker, supervisor: #{inspect(sup_id)},  worker id: #{inspect(worker_id)}"
    end)

    {timeout, opts} = split_timeout_opts(timeout_or_opts, opts)

    case validate_shutdown_opts(opts) do
      :ok ->
        get_partition_and_send(
          sup_id,
          :remove_standalone_worker,
          {worker_id, opts},
          {nil, worker_id},
          timeout
        )

      {:error, _} = error ->
        error
    end
  end

  @doc """
  get pid of standalone worker

  Returns `{:ok, pid}` for a live worker, or `{:error, :worker_not_found}` when
  the worker id is unknown, removed, or stopped.
  """
  @spec get_pid_standalone_worker(atom(), any(), non_neg_integer()) ::
          {:ok, pid()} | {:error, term()}
  def get_pid_standalone_worker(sup_id, worker_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, get pid of standalone worker, supervisor: #{inspect(sup_id)},  worker id: #{inspect(worker_id)}"
    end)

    get_partition_and_send(sup_id, :get_worker_pid, {worker_id, {:standalone, nil}}, timeout)
  end

  ## Group APIs ##

  @doc """
  Add a  worker to a group in the supervisor.
  Function's options follow `Worker` module.
  Support worker is function (mfa, anonymous function) or GenServer
  """
  @spec add_group_worker(
          atom(),
          atom(),
          {module(), atom(), list()} | fun() | module() | {module(), list()},
          list(),
          non_neg_integer()
        ) ::
          {:ok, atom()} | {:error, any()}
  def add_group_worker(sup_id, group_id, mfa_or_fun, opts, timeout \\ @default_time)

  def add_group_worker(sup_id, group_id, {m, f, a} = mfa, options, timeout)
      when is_list(options) and is_atom(m) and is_atom(f) and is_list(a) and group_id != nil do
    do_add_worker(
      sup_id,
      [fun: mfa, type: :group, parent: group_id] ++ options,
      timeout
    )
  end

  def add_group_worker(sup_id, group_id, fun, options, timeout)
      when is_list(options) and is_function(fun, 0) do
    do_add_worker(
      sup_id,
      [fun: {:fun, fun}, type: :group, parent: group_id] ++ options,
      timeout
    )
  end

  def add_group_worker(sup_id, group_id, module, options, timeout)
      when is_atom(module) and group_id != nil do
    add_group_worker(sup_id, group_id, {module, []}, options, timeout)
  end

  def add_group_worker(sup_id, group_id, {module, _init_arg} = worker, options, timeout)
      when is_atom(module) and group_id != nil do
    case convert_gen_server_specs(worker, options) do
      {:error, reason} = error ->
        Logger.error(
          "SuperWorker, Supervisor, invalid GenServer worker spec #{inspect(worker)}, reason: #{inspect(reason)}"
        )

        error

      options ->
        do_add_worker(
          sup_id,
          [type: :group, parent: group_id] ++ options,
          timeout
        )
    end
  end

  @doc """
  Add a group to the supervisor.
  Group's options follow docs in `Group` module.
  """
  @spec add_group(atom(), list(), non_neg_integer()) :: {:ok, atom()} | {:error, any()}
  def add_group(sup_id, options, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, add group, supervisor: #{inspect(sup_id)},  group options: #{inspect(options)}"
    end)

    with {:ok, group = %Group{}} <- Group.check_options(options) do
      group = %Group{group | supervisor: sup_id}

      get_partition_and_send(sup_id, :add_group, group, timeout)
    end
  end

  @doc """
  Send data to all workers in a group.
  """
  @spec broadcast_to_group(atom(), atom(), any(), non_neg_integer()) :: :ok | {:error, any()}
  def broadcast_to_group(sup_id, group_id, data, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, send data to all workers in group, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    get_partition_and_send(sup_id, :broadcast_to_group, {group_id, data}, timeout)
  end

  @doc """
  Send data to all workers in current group of worker.
  Using for communite between workers in the same group.
  """
  @spec broadcast_to_my_group(any()) :: :ok | {:error, any()}
  def broadcast_to_my_group(data) do
    group_id = get_my_group()
    sup_id = get_my_supervisor()

    cond do
      group_id == nil ->
        Logger.error("SuperWorker, Supervisor, group not found.")
        {:error, :group_not_found}

      sup_id == nil ->
        Logger.error("SuperWorker, Supervisor, supervisor not found.")
        {:error, :supervisor_not_found}

      true ->
        broadcast_to_group(sup_id, group_id, data)
    end
  end

  @doc """
  get current group id of worker.
  """
  @spec get_my_group() :: atom() | nil
  def get_my_group do
    Process.get({:supervisor, :group_id})
  end

  @doc """
  Send data to a worker in the group.
  """
  @spec send_to_group_worker(atom(), any(), any(), any(), non_neg_integer()) ::
          :ok | {:error, any()}
  def send_to_group_worker(sup_id, group_id, worker_id, data, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, send data to group worker, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    get_partition_and_send(sup_id, :send_to_group, {group_id, worker_id, data}, timeout)
  end

  @doc """
  Send data to a random worker in the group.
  """
  @spec send_to_group_random(atom(), any(), any(), non_neg_integer()) ::
          :ok | {:error, any()}
  def send_to_group_random(sup_id, group_id, data, timeout \\ @default_time) do
    with true <- running?(sup_id),
         {:ok, pid} <- query_target_partition(sup_id, group_id) do
      ApiHelper.call_api(pid, :send_to_group_random, {group_id, data}, timeout)
    end
  end

  @doc """
  Send data to other worker in the same group.
  """
  @spec send_to_my_group(any(), any()) ::
          :ok | {:error, any()}
  def send_to_my_group(worker_id, data) do
    group_id = get_my_group()
    sup_id = get_my_supervisor()

    cond do
      group_id == nil ->
        Logger.error("SuperWorker, Supervisor, group not found.")
        {:error, :group_not_found}

      sup_id == nil ->
        Logger.error("SuperWorker, Supervisor, supervisor not found.")
        {:error, :supervisor_not_found}

      true ->
        send_to_group_worker(sup_id, group_id, worker_id, data)
    end
  end

  @doc """
  Send data to a random worker in the same group.
  """
  @spec send_to_my_group_random(any()) ::
          :ok | {:error, any()}
  def send_to_my_group_random(data) do
    group_id = get_my_group()
    sup_id = get_my_supervisor()

    cond do
      group_id == nil ->
        Logger.error("SuperWorker, Supervisor, group not found.")
        {:error, :group_not_found}

      sup_id == nil ->
        Logger.error("SuperWorker, Supervisor, supervisor not found.")
        {:error, :supervisor_not_found}

      true ->
        send_to_group_random(sup_id, group_id, data)
    end
  end

  @doc """
  remove a worker out of group

  Trailing options (either instead of, or after, the timeout):
  `shutdown: :kill | :graceful` (default `:kill`) and `grace: ms`.
  With `:shutdown: :graceful`, GenServer workers run `terminate/2` and
  fun/MFA workers receive `{:super_worker_shutdown, ref}` before bounded
  force-kill escalation; worker state rows are cleaned exactly as for
  abrupt removal.
  """
  @spec remove_group_worker(atom(), any(), any(), non_neg_integer() | keyword(), keyword()) ::
          :ok | {:error, any()}
  def remove_group_worker(
        sup_id,
        group_id,
        worker_id,
        timeout_or_opts \\ @default_time,
        opts \\ []
      ) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, remove worker from group, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}, worker id: #{inspect(worker_id)}"
    end)

    {timeout, opts} = split_timeout_opts(timeout_or_opts, opts)

    case validate_shutdown_opts(opts) do
      :ok ->
        get_partition_and_send(
          sup_id,
          :remove_group_worker,
          {worker_id, group_id, opts},
          {group_id, worker_id},
          timeout
        )

      {:error, _} = error ->
        error
    end
  end

  @doc """
  remove group

  Trailing options as in `remove_group_worker/5` (`shutdown: :graceful`
  terminates every member gracefully before rows are cleaned).
  """
  @spec remove_group(atom(), any(), non_neg_integer() | keyword(), keyword()) ::
          :ok | {:error, any()}
  def remove_group(sup_id, group_id, timeout_or_opts \\ @default_time, opts \\ []) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, remove group, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    {timeout, opts} = split_timeout_opts(timeout_or_opts, opts)

    case validate_shutdown_opts(opts) do
      :ok -> get_partition_and_send(sup_id, :remove_group, {group_id, opts}, group_id, timeout)
      {:error, _} = error -> error
    end
  end

  @doc """
  count workers in group
  """
  @spec count_workers_in_group(atom(), any(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def count_workers_in_group(sup_id, group_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, count workers in group, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    get_partition_and_send(sup_id, :count_workers_in_group, group_id, timeout)
  end

  @doc """
  group is existed
  """
  @spec group_exists?(atom(), any(), non_neg_integer()) ::
          boolean() | {:error, any()}
  def group_exists?(sup_id, group_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, check group is existed, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    get_partition_and_send(sup_id, :group_exists, group_id, timeout)
  end

  @doc """
  get pid of group worker.
  """
  @spec get_pid_group_worker(atom(), any(), any(), non_neg_integer()) ::
          pid() | {:error, any()}
  def get_pid_group_worker(sup_id, group_id, worker_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, get pid of group worker, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}, worker id: #{inspect(worker_id)}"
    end)

    get_partition_and_send(sup_id, :get_worker_pid, {worker_id, {:group, group_id}}, timeout)
  end

  @doc """
  Restart a worker in group
  """
  @spec restart_group_worker(atom(), any, any, non_neg_integer()) ::
          {:ok, atom()} | {:error, any()}
  def restart_group_worker(sup_id, group_id, worker_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, restart group worker, supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}, worker id: #{inspect(worker_id)}"
    end)

    get_partition_and_send(sup_id, :restart_group_worker, {group_id, worker_id}, timeout)
  end

  @doc """
  Restart all workers in group
  """
  @spec restart_group(atom(), any, non_neg_integer()) :: {:ok, atom()} | {:error, any()}
  def restart_group(sup_id, group_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, restart group , supervisor: #{inspect(sup_id)},  group id: #{inspect(group_id)}"
    end)

    get_partition_and_send(sup_id, :restart_group, group_id, timeout)
  end

  @doc """
  Adds many workers to a group in one call, reporting a per-worker outcome.

  `workers` is a list of `{spec, opts}` tuples (same spec/opts shapes as
  `add_group_worker/5`). Returns `{:ok, [{id, {:ok, id} | {:error, reason}}]}`
  in input order; a duplicate or invalid entry fails only itself, valid
  entries are still spawned.
  """
  @spec add_group_workers(atom(), any(), list(), non_neg_integer()) ::
          {:ok, [{any(), {:ok, any()} | {:error, any()}}]}
  def add_group_workers(sup_id, group_id, workers, timeout \\ @default_time)
      when is_list(workers) do
    outcomes =
      Enum.map(workers, fn item ->
        {spec, opts} = bulk_item(item)
        id_hint = Keyword.get(opts, :id)
        result = add_group_worker(sup_id, group_id, spec, opts, timeout)
        {bulk_outcome_id(result, id_hint), result}
      end)

    {:ok, outcomes}
  end

  @doc """
  Resizes a group to `target_count` workers without disturbing the
  workers that stay. Scale-up spawns workers from the template
  `{spec, opts}` (generated ids); scale-down removes the largest worker
  ids first (deterministic). Returns `{:ok, resulting_count}`.
  A template is required to scale up.
  """
  @spec resize_group(atom(), any(), non_neg_integer(), any(), keyword(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, any()}
  def resize_group(
        sup_id,
        group_id,
        target,
        template \\ nil,
        template_opts \\ [],
        timeout \\ @default_time
      ) do
    if is_integer(target) and target >= 0 do
      do_resize_group(sup_id, group_id, target, template, template_opts, timeout)
    else
      {:error, {:invalid_options, {:target, target}}}
    end
  end

  defp do_resize_group(sup_id, group_id, target, nil, _template_opts, timeout) do
    get_partition_and_send(
      sup_id,
      :resize_group,
      {group_id, target, nil},
      group_id,
      timeout
    )
  end

  defp do_resize_group(sup_id, group_id, target, template, template_opts, timeout) do
    with {:ok, options} <- build_worker_config(:group, group_id, template, template_opts),
         {:ok, worker} <- Worker.from_config(options) do
      get_partition_and_send(
        sup_id,
        :resize_group,
        {group_id, target, worker},
        group_id,
        timeout
      )
    end
  end

  @doc """
  Replaces a running group worker's fun/MFA and options under the same
  worker id, preserving group membership. The new spec is validated
  first, so an invalid spec leaves the live worker untouched; the old
  process is then terminated (see `shutdown: :graceful` / `grace: ms`
  trailing options, extracted from `opts`) and the new spec spawned.
  Returns `{:ok, worker_id}` or `{:error, :worker_not_found}`.
  """
  @spec replace_group_worker(atom(), any(), any(), any(), keyword(), non_neg_integer()) ::
          {:ok, any()} | {:error, any()}
  def replace_group_worker(
        sup_id,
        group_id,
        worker_id,
        spec,
        opts \\ [],
        timeout \\ @default_time
      ) do
    {shutdown_opts, worker_opts} = Keyword.split(opts, [:shutdown, :grace])

    with :ok <- validate_shutdown_opts(shutdown_opts),
         {:ok, options} <- build_worker_config(:group, group_id, spec, worker_opts),
         {:ok, worker} <- Worker.from_config(options ++ [id: worker_id]) do
      get_partition_and_send(
        sup_id,
        :replace_group_worker,
        {group_id, worker, shutdown_opts},
        {group_id, worker_id},
        timeout
      )
    end
  end

  ## Chan APIs ##

  @doc """
  Add a worker to the chain in supervisor.
  """
  @spec add_chain_worker(
          atom(),
          atom(),
          {module(), atom(), list()} | fun() | module() | {module(), list()},
          list(),
          non_neg_integer()
        ) ::
          {:ok, atom()} | {:error, any()}
  def add_chain_worker(sup_id, chain_id, mfa_or_fun, opts, timeout \\ @default_time)

  def add_chain_worker(sup_id, chain_id, {m, f, a} = mfa, options, timeout)
      when is_list(options) and is_atom(m) and is_atom(f) and is_list(a) do
    do_add_worker(
      sup_id,
      [fun: mfa, type: :chain, parent: chain_id] ++ options,
      timeout
    )
  end

  def add_chain_worker(sup_id, chain_id, fun, options, timeout)
      when is_list(options) and is_function(fun, 1) do
    do_add_worker(
      sup_id,
      [fun: {:fun, fun}, type: :chain, parent: chain_id] ++ options,
      timeout
    )
  end

  @doc """
  Add a chain to the supervisor.
  Chain's options follow docs in `Chain` module.
  """
  @spec add_chain(atom(), list(), non_neg_integer()) ::
          {:ok, atom()} | {:error, any()}
  def add_chain(sup_id, options, timeout \\ 5_000) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, add chain to supervisor , supervisor: #{inspect(sup_id)},  chain options: #{inspect(options)}"
    end)

    with {:ok, chain} <- Chain.check_options(options) do
      %Chain{} = chain
      chain = %{chain | supervisor: sup_id}

      get_partition_and_send(sup_id, :add_chain, chain, timeout)
    end
  end

  @doc """
  Send data to the entry worker in the chain.
  If chain doesn't has any worker, it will be dropped.
  """
  @spec send_to_chain(atom(), any(), any(), non_neg_integer()) ::
          {:ok, any()} | {:error, any()}
  def send_to_chain(sup_id, chain_id, data, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, send data to chain, supervisor: #{inspect(sup_id)},  chain: #{inspect(chain_id)}"
    end)

    get_partition_and_send(sup_id, :add_data_to_chain, {chain_id, data}, timeout)
  end

  @doc """
  count workers in chain
  """
  @spec count_workers_in_chain(atom(), any(), non_neg_integer()) ::
          {:ok, pos_integer} | {:error, any()}
  def count_workers_in_chain(sup_id, chain_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, count workers in chain, supervisor: #{inspect(sup_id)},  chain id: #{inspect(chain_id)}"
    end)

    get_partition_and_send(sup_id, :count_workers_in_chain, chain_id, timeout)
  end

  @doc """
  remove a worker from chain.

  Trailing options (either instead of, or after, the timeout):
  `shutdown: :kill | :graceful` (default `:kill`) and `grace: ms`.
  Chain worker processes handle `{:super_worker_shutdown, ref}` by
  exiting with `:shutdown`; routing and state rows are cleaned exactly
  as for abrupt removal.
  """
  @spec remove_chain_worker(atom(), any(), any(), non_neg_integer() | keyword(), keyword()) ::
          :ok | {:error, term()}
  def remove_chain_worker(
        sup_id,
        chain_id,
        worker_id,
        timeout_or_opts \\ @default_time,
        opts \\ []
      ) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, remove worker in chain, supervisor: #{inspect(sup_id)},  chain: #{inspect(chain_id)}, worker: #{inspect(worker_id)}"
    end)

    {timeout, opts} = split_timeout_opts(timeout_or_opts, opts)

    case validate_shutdown_opts(opts) do
      :ok ->
        get_partition_and_send(
          sup_id,
          :remove_chain_worker,
          {worker_id, chain_id, opts},
          {chain_id, worker_id},
          timeout
        )

      {:error, _} = error ->
        error
    end
  end

  @doc """
  remove chain.

  Trailing options as in `remove_chain_worker/5` (`shutdown: :graceful`
  terminates every chain worker gracefully before routing rows are cleaned).
  """
  @spec remove_chain(atom(), any(), non_neg_integer() | keyword(), keyword()) ::
          :ok | {:error, term()}
  def remove_chain(sup_id, chain_id, timeout_or_opts \\ @default_time, opts \\ []) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, remove chain, #{inspect(sup_id)}, #{inspect(chain_id)}"
    end)

    {timeout, opts} = split_timeout_opts(timeout_or_opts, opts)

    case validate_shutdown_opts(opts) do
      :ok -> get_partition_and_send(sup_id, :remove_chain, {chain_id, opts}, chain_id, timeout)
      {:error, _} = error -> error
    end
  end

  @doc """
  get pid of chain worker
  """
  @spec get_pid_chain_worker(atom(), any(), any(), non_neg_integer()) ::
          {:ok, any()} | {:error, any()}
  def get_pid_chain_worker(sup_id, chain_id, worker_id, timeout \\ @default_time) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, get pid of chain worker, #{inspect(sup_id)}, #{inspect(chain_id)}, #{inspect(worker_id)}"
    end)

    get_partition_and_send(sup_id, :get_worker_pid, {worker_id, {:chain, chain_id}}, timeout)
  end

  @doc """
  Adds many workers to a chain in one call, reporting a per-worker outcome.

  `workers` is a list of `{spec, opts}` tuples (same spec/opts shapes as
  `add_chain_worker/5`). Returns `{:ok, [{id, {:ok, id} | {:error, reason}}]}`
  in input order; failures affect only their own entry.
  """
  @spec add_chain_workers(atom(), any(), list(), non_neg_integer()) ::
          {:ok, [{any(), {:ok, any()} | {:error, any()}}]}
  def add_chain_workers(sup_id, chain_id, workers, timeout \\ @default_time)
      when is_list(workers) do
    outcomes =
      Enum.map(workers, fn item ->
        {spec, opts} = bulk_item(item)
        id_hint = Keyword.get(opts, :id)
        result = add_chain_worker(sup_id, chain_id, spec, opts, timeout)
        {bulk_outcome_id(result, id_hint), result}
      end)

    {:ok, outcomes}
  end

  @doc """
  Resizes a chain node to `target_count` replicas in place, preserving
  node order and routing. `worker_id` may be the node id or any of its
  replica ids (`{:multi_workers, node_id, i}`). Scale-up adds replicas
  with the next indexes using the node's existing spec; scale-down
  removes the highest replica indexes first. Trailing `opts` accept
  `shutdown: :graceful` and `grace: ms` for removed replicas.
  Returns `{:ok, resulting_replica_count}` or
  `{:error, :worker_not_found}` when the node does not exist.
  """
  @spec scale_chain_worker(atom(), any(), any(), non_neg_integer(), keyword(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, any()}
  def scale_chain_worker(
        sup_id,
        chain_id,
        worker_id,
        target,
        opts \\ [],
        timeout \\ @default_time
      ) do
    case validate_shutdown_opts(opts) do
      :ok ->
        get_partition_and_send(
          sup_id,
          :scale_chain_worker,
          {chain_id, worker_id, target, opts},
          chain_id,
          timeout
        )

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Replaces a running chain worker's fun/MFA and options under the same
  id and order, preserving chain order and routing. The new spec is
  validated first; the old process is then terminated (trailing
  `shutdown: :graceful` / `grace: ms` options honoured) and the new
  spec spawned in its place. Returns `{:ok, worker_id}` or
  `{:error, :worker_not_found}`.
  """
  @spec replace_chain_worker(atom(), any(), any(), any(), keyword(), non_neg_integer()) ::
          {:ok, any()} | {:error, any()}
  def replace_chain_worker(
        sup_id,
        chain_id,
        worker_id,
        spec,
        opts \\ [],
        timeout \\ @default_time
      ) do
    {shutdown_opts, worker_opts} = Keyword.split(opts, [:shutdown, :grace])

    with :ok <- validate_shutdown_opts(shutdown_opts),
         {:ok, options} <- build_worker_config(:chain, chain_id, spec, worker_opts),
         {:ok, worker} <- Worker.from_config(options ++ [id: worker_id]) do
      get_partition_and_send(
        sup_id,
        :replace_chain_worker,
        {chain_id, worker, shutdown_opts},
        {chain_id, worker_id},
        timeout
      )
    end
  end

  ## Call Backs

  @impl true
  def init(supervisor = %Supervisor{}) do
    case link_process(supervisor) do
      {:ok, _} ->
        # Initialize the table for the supervisor
        table = Db.init(supervisor.id)

        supervisor = %{supervisor | table: table}

        SuperWorker.Log.debug(fn ->
          "SuperWorker, Supervisor, created table for #{inspect(supervisor.id)}"
        end)

        Db.put_sup_info(supervisor.table, :master, supervisor)

        {partitions, partition_refs} = Partition.init_additional_partitions(supervisor)
        list_partition_ids = Map.keys(partitions)

        notify_partitions(partitions)

        # Publish this instance for running_supervisors/0.
        TermStorage.put(registry_key(supervisor.id), %{
          pid: self(),
          started_at: System.system_time(:millisecond)
        })

        {:ok,
         %{
           supervisor: supervisor,
           partitions: partitions,
           partition_refs: partition_refs,
           partition_ids: list_partition_ids,
           cache: %{},
           stopping: false
         }}

      failed ->
        Logger.error(
          "SuperWorker, Supervisor, failed to init partitions/link process, reason: #{inspect(failed)}"
        )

        {:error, :failed_to_init}
    end
  end

  @impl true
  def handle_call({:query_target_partition, data}, _from, state) do
    order = Utils.get_hash_order(data, state.supervisor.num_partitions)

    # Try cache first
    cached_pid = get_from_cache(state, {:partition, order})

    case cached_pid do
      nil ->
        # Not in cache, do lookup
        pid = Map.get(state.partitions, order, {:error, :not_found_partition})

        # Cache the result if it's a valid pid
        state =
          case pid do
            {:error, _} -> state
            _ -> put_in_cache(state, {:partition, order}, pid)
          end

        {:reply, pid, state}

      pid when is_pid(pid) ->
        {:reply, pid, state}
    end
  end

  def handle_call(:supervisor_info, _from, state) do
    table = state.supervisor.table

    {:ok, groups} = Db.get_all_groups(table)
    {:ok, chains} = Db.get_all_chains(table)
    {:ok, num_standalone} = Db.count_workers_by_parent(table, {:standalone, nil})
    {:ok, workers} = Db.get_all_workers(table)

    partitions =
      state.partitions
      |> Enum.map(fn {id, pid} ->
        %{
          id: id,
          pid: pid,
          alive?: Process.alive?(pid),
          message_queue_len: Utils.count_msgs(pid)
        }
      end)
      |> Enum.sort_by(& &1.id)

    info = %{
      id: state.supervisor.id,
      num_partitions: state.supervisor.num_partitions,
      partitions: partitions,
      num_groups: length(groups),
      num_chains: length(chains),
      num_standalone_workers: num_standalone,
      total_worker_processes: length(workers)
    }

    {:reply, {:ok, info}, state}
  end

  def handle_call(:list_groups, _from, state) do
    table = state.supervisor.table

    groups =
      case Db.get_all_groups(table) do
        {:ok, groups} ->
          Enum.map(groups, fn group ->
            %{
              id: group.id,
              restart_strategy: group.restart_strategy,
              worker_ids: worker_ids_for(table, {:group, group.id})
            }
          end)
      end

    {:reply, {:ok, groups}, state}
  end

  def handle_call(:list_chains, _from, state) do
    table = state.supervisor.table

    chains =
      case Db.get_all_chains(table) do
        {:ok, chains} ->
          Enum.map(chains, fn chain ->
            %{
              id: chain.id,
              restart_strategy: chain.restart_strategy,
              send_type: chain.send_type,
              queue_length: chain.queue_length,
              worker_ids: worker_ids_for(table, {:chain, chain.id})
            }
          end)
      end

    {:reply, {:ok, chains}, state}
  end

  def handle_call(:list_standalone_workers, _from, state) do
    table = state.supervisor.table

    workers =
      case Db.get_all_standalone_worker_infos(table) do
        {:ok, workers} ->
          Enum.map(workers, fn worker ->
            %{
              id: worker.id,
              name: worker.name,
              restart_strategy: worker.restart_strategy
            }
          end)
          |> Enum.sort_by(& &1.id)
      end

    {:reply, {:ok, workers}, state}
  end

  def handle_call({:stop_supervisor, shutdown_type}, _from, state) do
    Enum.each(state.partitions, fn {id, pid} ->
      ApiHelper.internal_call_api_no_reply(pid, :stop_supervisor, shutdown_type)
      Logger.info("SuperWorker, Supervisor, sent stop signal to partition: #{id}")
    end)

    # Clear cache on stop
    state =
      state
      |> clear_cache()
      |> Map.put(:stopping, true)

    {:reply, :ok, state}
  end

  @impl true
  def handle_info({:partition_started, _partition_id}, state) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, Partition started."
    end)

    {:noreply, state}
  end

  @impl true
  def handle_info({:partition_stopped, partition_id}, state) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, Partition stopped: #{inspect(partition_id)}"
    end)

    count_stopped_partition(state, partition_id)
  end

  # A monitored partition died:
  # - while stopping: it exited as part of deliberate shutdown;
  # - otherwise: restart it so one bad partition cannot take down the whole
  #   supervisor.
  # Partitions are monitored (not linked) so this never changes the link
  # semantics between the supervisor and its owner process.
  @impl true
  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    case Map.get(state.partition_refs, ref) do
      nil ->
        SuperWorker.Log.debug(fn ->
          "SuperWorker, Supervisor, unknown process down, ref: #{inspect(ref)}"
        end)

        {:noreply, state}

      partition_id ->
        if state.stopping do
          count_stopped_partition(state, partition_id)
        else
          Logger.error(
            "SuperWorker, Supervisor, partition #{inspect(partition_id)} crashed, restarting it, reason: #{inspect(reason)}"
          )

          {:noreply, restart_partition(state, partition_id)}
        end
    end
  end

  defp count_stopped_partition(state, partition_id) do
    stopped = MapSet.put(Map.get(state, :stopped_partitions, MapSet.new()), partition_id)

    if MapSet.size(stopped) == state.supervisor.num_partitions do
      {:stop, :normal, state}
    else
      {:noreply, Map.put(state, :stopped_partitions, stopped)}
    end
  end

  defp restart_partition(state, partition_id) do
    # Guard against spawn failures (e.g. badarg) crashing the master.
    info =
      try do
        Partition.restart_partition(state.supervisor, partition_id)
      catch
        kind, reason -> {:error, {kind, reason}}
      end

    case info do
      {:ok, ^partition_id, pid, ref} ->
        partitions = Map.put(state.partitions, partition_id, pid)
        partition_refs = Map.put(state.partition_refs, ref, partition_id)

        notify_partitions(partitions)

        # Cached partition pids may point to the crashed process.
        state
        |> Map.put(:partitions, partitions)
        |> Map.put(:partition_refs, partition_refs)
        |> clear_cache()

      {:error, reason} ->
        Logger.error(
          "SuperWorker, Supervisor, failed to restart partition #{inspect(partition_id)}, it stays down, reason: #{inspect(reason)}"
        )

        state
    end
  end

  defp notify_partitions(partitions) do
    Enum.each(partitions, fn {_, pid} ->
      msg = Message.new(:partition_list, pid, partitions)
      send(pid, {:internal_api, msg})
    end)
  end

  # Cache helper functions
  defp get_from_cache(state, key) do
    Map.get(state.cache || %{}, key)
  end

  defp put_in_cache(state, key, value) do
    cache = Map.get(state, :cache, %{})
    %{state | cache: Map.put(cache, key, value)}
  end

  defp clear_cache(state) do
    %{state | cache: %{}}
  end

  # Introspection helpers

  defp registry_key(sup_id), do: {@registry_prefix, sup_id}

  defp worker_ids_for(table, parent) do
    case Db.get_worker_infos_by_parent(table, parent) do
      {:ok, infos} -> Enum.map(infos, & &1.id)
    end
  end

  defp call_master(sup_id, call, timeout) do
    if running?(sup_id) do
      try do
        GenServer.call(sup_id, call, timeout)
      catch
        :exit, {:timeout, _} ->
          Logger.error(
            "SuperWorker, Supervisor, call #{inspect(call)} on supervisor #{inspect(sup_id)} timed out"
          )

          {:error, :timeout}

        :exit, reason ->
          Logger.error(
            "SuperWorker, Supervisor, call #{inspect(call)} on supervisor #{inspect(sup_id)} failed, reason: #{inspect(reason)}"
          )

          {:error, :supervisor_not_responding}
      end
    else
      {:error, :supervisor_not_found}
    end
  end

  @impl true
  def terminate(_reason, state) do
    # Best-effort deregistration; dead entries are also cleaned lazily by
    # running_supervisors/0 (e.g. after a hard kill).
    TermStorage.delete(registry_key(state.supervisor.id))
    :ok
  end

  ## Private Functions

  defp query_target_partition(supervisor_id, data) do
    # Implement logic to get target partition

    result = GenServer.call(supervisor_id, {:query_target_partition, data})
    {:ok, result}
  catch
    :exit, reason ->
      Logger.error(
        "SuperWorker, Supervisor, failed to query target partition, reason: #{inspect(reason)}"
      )

      {:error, :failed_to_query}

    :error, reason ->
      Logger.error(
        "SuperWorker, Supervisor, failed to query target partition, reason: #{inspect(reason)}"
      )

      {:error, :failed_to_query}
  end

  defp link_process(supervisor = %Supervisor{}) do
    # Support for link to remote process
    cond do
      is_pid(supervisor.link) ->
        Process.link(supervisor.link)
        {:ok, :linked}

      supervisor.link == true || supervisor.link == false ->
        {:ok, :linked}

      true ->
        {:error, {:invalid_link, supervisor.link}}
    end
  end

  # Start the supervisor main processes.
  defp do_start_supervisor(opts = %Supervisor{}) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, starting supervisor with options: #{inspect(opts)}"
    end)

    # Start main process of the supervisor
    case opts.link do
      true ->
        SuperWorker.Log.debug(fn -> "SuperWorker, Supervisor, starting supervisor with link." end)
        opts = %{opts | linked_pids: self()}
        start_link(opts)

      _ ->
        SuperWorker.Log.debug(fn ->
          "SuperWorker, Supervisor, starting supervisor without link."
        end)

        start(opts)
    end
  end

  defp get_pid(id) when is_atom(id) do
    case Process.whereis(id) do
      nil ->
        {:error, :not_running}

      pid ->
        {:ok, pid}
    end
  end

  defp convert_gen_server_specs(f, opts) do
    case Parser.convert_regular_child_spec(f) do
      {:ok, gen_sever_options = %{mfa: mfa}} ->
        default_options =
          gen_sever_options
          |> Map.delete(:mfa)
          |> Map.delete(:options)
          |> Map.to_list()

        Keyword.merge([{:fun, mfa} | default_options], opts)

      {:error, _reason} = error ->
        error
    end
  end

  defp get_partition_and_send(sup_id, api, params, timeout) do
    get_partition_and_send(sup_id, api, params, params, timeout)
  end

  defp get_partition_and_send(sup_id, api, params, partition_info, timeout) do
    with true <- running?(sup_id),
         {:ok, pid} <- query_target_partition(sup_id, partition_info) do
      SuperWorker.Log.debug(fn ->
        "SuperWorker, Supervisor, sending api #{inspect(api)} to partition #{inspect(pid)}"
      end)

      ApiHelper.call_api(pid, api, params, timeout)
    else
      false ->
        Logger.error("SuperWorker, Supervisor, not found supervisor for send api")
        {:error, :supervisor_not_found}

      {:error, reason} = error ->
        Logger.error(
          "SuperWorker, Supervisor, error when processing api #{inspect(api)}, reason: #{inspect(reason)}"
        )

        error
    end
  end

  # Removal APIs accept trailing shutdown options either in place of the
  # timeout argument (`remove_group_worker(sup, group, worker, shutdown:
  # :graceful)`) or after it (`remove_group_worker(sup, group, worker,
  # 5_000, shutdown: :graceful, grace: 200)`). Existing callers passing a
  # plain timeout keep working unchanged.
  defp split_timeout_opts(timeout_or_opts, opts) when is_list(timeout_or_opts) do
    {@default_time, opts ++ timeout_or_opts}
  end

  defp split_timeout_opts(timeout, opts), do: {timeout, opts}

  defp validate_shutdown_opts(opts) do
    case Termination.normalize_opts(opts) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  # Builds the Worker.from_config/1 options for a user spec in the same
  # shapes add_*_worker/5 accepts: {m, f, a} MFA, {:fun, fun}, fun/0|1,
  # {GenServerModule, init_arg}, or a bare GenServer module.
  defp build_worker_config(type, parent, {m, f, a} = _spec, opts)
       when is_atom(m) and is_atom(f) and is_list(a) and is_list(opts) do
    {:ok, [fun: {m, f, a}, type: type, parent: parent] ++ opts}
  end

  defp build_worker_config(type, parent, {:fun, fun} = _spec, opts)
       when is_function(fun) and is_list(opts) do
    {:ok, [fun: {:fun, fun}, type: type, parent: parent] ++ opts}
  end

  defp build_worker_config(type, parent, fun, opts) when is_function(fun) and is_list(opts) do
    {:ok, [fun: {:fun, fun}, type: type, parent: parent] ++ opts}
  end

  defp build_worker_config(type, parent, {module, _init_arg} = spec, opts)
       when is_atom(module) and is_list(opts) do
    case convert_gen_server_specs(spec, opts) do
      {:error, _} = error -> error
      options -> {:ok, [type: type, parent: parent] ++ options}
    end
  end

  defp build_worker_config(type, parent, module, opts)
       when is_atom(module) and is_list(opts) do
    build_worker_config(type, parent, {module, []}, opts)
  end

  defp build_worker_config(_type, _parent, spec, _opts) do
    {:error, {:invalid_options, {:invalid_worker_spec, spec}}}
  end

  @spec bulk_item(any()) :: {any(), keyword()}
  defp bulk_item({spec, opts}) when is_list(opts), do: {spec, opts}
  defp bulk_item(spec), do: {spec, []}

  @spec bulk_outcome_id({:ok, any()} | {:error, any()}, any()) :: any()
  defp bulk_outcome_id({:ok, id}, _hint), do: id
  defp bulk_outcome_id({:error, _}, hint), do: hint

  @spec do_add_worker(atom(), list(), non_neg_integer()) ::
          {:ok, any()} | {:error, any()}
  defp do_add_worker(sup_id, options, timeout) do
    SuperWorker.Log.debug(fn ->
      "SuperWorker, Supervisor, starting worker with options: #{inspect(options)}"
    end)

    with {:ok, worker} <- Worker.from_config(options) do
      get_partition_and_send(sup_id, :start_worker, worker, {worker.parent, worker.id}, timeout)
    end
  end
end
