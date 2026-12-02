defmodule Genswarms.Telegram.IngressPollHealthTest do
  use ExUnit.Case

  import ExUnit.CaptureLog

  alias Genswarms.Telegram.Client.Fake
  alias Genswarms.Telegram.Objects.Ingress

  setup do
    dir = Path.join(System.tmp_dir!(), "gst-poll-health-#{System.unique_integer([:positive])}")
    Application.put_env(:genswarms_telegram, :state_dir, dir)

    on_exit(fn ->
      Application.delete_env(:genswarms_telegram, :state_dir)
      File.rm_rf(dir)
    end)

    {:ok, fake} = Fake.start_link()
    {:ok, fake: fake}
  end

  defp ingress(fake, extra \\ %{}) do
    {:ok, state} =
      Ingress.init(
        Map.merge(
          %{
            bot_token: "secret-token",
            client: Fake,
            client_opts: [fake: fake],
            poll_enabled: false
          },
          extra
        )
      )

    state
  end

  # The snapshot exactly as a health monitor sees it: the JSON `status` reply.
  defp status(state) do
    {:reply, body, _state} = Ingress.handle_message(:monitor, %{"action" => "status"}, state)
    Jason.decode!(body)
  end

  defp poll_result(state, result) do
    {{:noreply, state}, _log} =
      with_log(fn -> Ingress.handle_info({:telegram_poll_result, result}, state) end)

    state
  end

  test "disabled polling is reported explicitly and is not unhealthy", %{fake: fake} do
    snapshot = fake |> ingress() |> status()

    assert snapshot["ok"] == true
    assert snapshot["poll_enabled"] == false
    assert snapshot["last_poll_ok_ms"] == nil
    assert snapshot["last_error"] == nil
    assert snapshot["poll_failures"] == 0
    # status never touches Telegram
    assert Fake.calls(fake) == []
  end

  test "enabled polling is reported as enabled", %{fake: fake} do
    # flipped after init/1 so no poll timer is armed in the test process
    state = %{ingress(fake) | poll_enabled: true}
    assert status(state)["poll_enabled"] == true
  end

  test "successful poll stamps last_poll_ok_ms and clears last_error", %{fake: fake} do
    state = poll_result(ingress(fake), {:error, {:failed, 500, "Internal Server Error"}})
    assert status(state)["last_error"] =~ "500"

    snapshot = state |> poll_result({:ok, [], 1}) |> status()

    assert is_integer(snapshot["last_poll_ok_ms"])
    assert snapshot["last_error"] == nil
    assert snapshot["poll_failures"] == 0
  end

  test "Telegram poll error records last_error and bumps the failure count", %{fake: fake} do
    state =
      fake
      |> ingress()
      |> poll_result({:error, {:failed, 409, "Conflict: terminated by other getUpdates"}})
      |> poll_result({:error, {:failed, 502, "Bad Gateway for secret-token"}})

    snapshot = status(state)

    assert snapshot["poll_failures"] == 2
    assert snapshot["conflict_count"] == 1
    assert snapshot["last_error"] =~ "502"
    refute snapshot["last_error"] =~ "secret-token"
    assert snapshot["last_poll_ok_ms"] == nil
  end

  test "poll task crash records last_error and bumps the failure count", %{fake: fake} do
    task = spawn(fn -> :ok end)
    ref = Process.monitor(task)
    state = Map.merge(ingress(fake), %{poll_ref: ref, poll_pid: task})

    {{:noreply, state}, _log} =
      with_log(fn -> Ingress.handle_info({:DOWN, ref, :process, task, :boom}, state) end)

    snapshot = status(state)

    assert snapshot["poll_failures"] == 1
    assert snapshot["last_error"] =~ "boom"
  end

  test "poll_health_sink carries last_error too", %{fake: fake} do
    test_pid = self()
    state = ingress(fake, %{poll_health_sink: fn m -> send(test_pid, {:sink, m}) end})

    state = poll_result(state, {:error, {:failed, 500, "Internal Server Error"}})
    assert_receive {:sink, %{last_error: error, poll_failures: 1}}
    assert error =~ "500"

    poll_result(state, {:ok, [], 1})
    assert_receive {:sink, %{last_error: nil, poll_failures: 0}}
  end
end
