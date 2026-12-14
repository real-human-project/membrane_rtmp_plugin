defmodule Membrane.RTMP.Source.ClientHandlerImpl do
  @moduledoc """
  An implementation of `Membrane.RTMPServer.ClienHandlerBehaviour` compatible with the
  `Membrane.RTMP.Source` element.
  """

  @behaviour Membrane.RTMPServer.ClientHandler

  defstruct []

  @impl true
  def handle_init(_opts) do
    %{
      source_pid: nil,
      buffered: []
    }
  end

  @impl true
  def handle_info({:send_me_data, source_pid}, state) do
    messages = Enum.reverse(state.buffered)
    state = %{state | source_pid: source_pid, buffered: []}
    Enum.each(messages, &send(source_pid, &1))
    state
  end

  @impl true
  def handle_info({:video_message_rejected, _details} = notification, state) do
    forward_message(notification, state)
  end

  @impl true
  def handle_info(_other, state) do
    state
  end

  @impl true
  def handle_data_available(payload, state) do
    forward_message({:data, payload}, state)
  end

  @impl true
  def handle_connection_closed(state) do
    if state.source_pid != nil, do: send(state.source_pid, :connection_closed)
    state
  end

  @impl true
  def handle_delete_stream(state) do
    if state.source_pid != nil, do: send(state.source_pid, :delete_stream)
    state
  end

  defp forward_message(message, %{source_pid: nil} = state) do
    %{state | buffered: [message | state.buffered]}
  end

  defp forward_message(message, state) do
    send(state.source_pid, message)
    state
  end
end
