defmodule Membrane.RTMP.MessagesTest do
  use ExUnit.Case, async: true

  alias Membrane.RTMP.Header
  alias Membrane.RTMP.MessageHandler
  alias Membrane.RTMP.Source
  alias Membrane.RTMP.Source.ClientHandlerImpl
  alias Membrane.RTMP.SourceBin
  alias Membrane.RTMPServer.ClientHandler
  alias Membrane.RTMP.Messages.AdditionalMedia
  alias Membrane.RTMP.Messages.Anonymous
  alias Membrane.RTMP.Messages.Connect
  alias Membrane.RTMP.Messages.CreateStream
  alias Membrane.RTMP.Messages.DeleteStream
  alias Membrane.RTMP.Messages.FCPublish
  alias Membrane.RTMP.Messages.OnExpectAdditionalMedia
  alias Membrane.RTMP.Messages.OnMetaData
  alias Membrane.RTMP.Messages.Publish
  alias Membrane.RTMP.Messages.ReleaseStream
  alias Membrane.RTMP.Messages.SetDataFrame
  alias Membrane.RTMP.Messages.Video

  test "rejects an unknown enhanced video FourCC and processes the next AVC message" do
    malformed = <<0x91, 111, 170, 64, 93>>
    valid = <<0x27, 1, 0, 0, 0, 0, 0, 0, 2, 9, 0xF0>>
    state = MessageHandler.init(%{socket: nil, use_ssl?: false})
    malformed_header = Header.new(chunk_stream_id: 6, type_id: 9, body_size: byte_size(malformed))
    valid_header = Header.new(chunk_stream_id: 6, type_id: 9, body_size: byte_size(valid))

    assert {state, [{:video_message_rejected, details}, {:data_available, flv}]} =
             MessageHandler.handle_client_messages(
               [
                 {malformed_header, %Video{data: malformed}},
                 {valid_header, %Video{data: valid}}
               ],
               state
             )

    assert state.header_sent?

    assert details == %{
             first_byte: 0x91,
             four_cc_hex: "6faa405d",
             payload_length: 5,
             reason: :unsupported_video_four_cc
           }

    assert {:ok, _header, body} = Membrane.FLV.Parser.parse_header(flv)
    assert {:ok, [packet], _rest} = Membrane.FLV.Parser.parse_body(body)
    assert packet.codec == :H264
    assert packet.payload == <<0, 0, 0, 2, 9, 0xF0>>
  end

  test "preserves every supported enhanced video FourCC" do
    for four_cc <- ["av01", "vp09", "hvc1"] do
      data = <<0x90, four_cc::binary>>
      header = Header.new(chunk_stream_id: 6, type_id: 9, body_size: byte_size(data))
      state = MessageHandler.init(%{socket: nil, use_ssl?: false})

      assert {_state, [{:data_available, _flv}]} =
               MessageHandler.handle_client_messages([{header, %Video{data: data}}], state)
    end
  end

  test "forwards a rejection from the client handler through Source and SourceBin" do
    malformed = <<0x91, 111, 170, 64, 93>>
    valid = <<0x27, 1, 0, 0, 0, 0, 0, 0, 2, 9, 0xF0>>

    wire =
      Enum.map_join([malformed, valid], fn data ->
        Header.new(chunk_stream_id: 6, type_id: 9, body_size: byte_size(data))
        |> Header.serialize()
        |> Kernel.<>(data)
      end)

    {:ok, state} =
      ClientHandler.init(
        socket: :unused,
        use_ssl?: false,
        server: self(),
        handle_new_client: nil,
        client_timeout: 0
      )

    handler_state =
      %{}
      |> ClientHandlerImpl.handle_init()
      |> then(&ClientHandlerImpl.handle_info({:send_me_data, self()}, &1))

    state = %{
      state
      | handler: ClientHandlerImpl,
        handler_state: handler_state,
        published?: true,
        notified_about_client?: true,
        buffers_demanded: 1,
        message_parser_state: %{state.message_parser_state | state_machine: :connected}
    }

    assert {:noreply, state} = ClientHandler.handle_info({:tcp, :unused, wire}, state)
    assert state.published?
    assert state.buffers_demanded == 0
    assert_receive {:video_message_rejected, details} = notification
    assert details.four_cc_hex == "6faa405d"
    assert_receive {:data, _flv}

    assert {[notify_parent: ^notification], ^state} =
             Source.handle_info(notification, %{}, state)

    assert {[notify_parent: ^notification], ^state} =
             SourceBin.handle_child_notification(notification, :src, %{}, state)
  end

  test "buffers rejection notifications until the source requests its data" do
    notification =
      {:video_message_rejected,
       %{
         first_byte: 0x91,
         four_cc_hex: "6faa405d",
         payload_length: 5,
         reason: :unsupported_video_four_cc
       }}

    state = ClientHandlerImpl.handle_init(%{})
    state = ClientHandlerImpl.handle_info(notification, state)
    state = ClientHandlerImpl.handle_data_available(<<1, 2, 3>>, state)
    state = ClientHandlerImpl.handle_info({:send_me_data, self()}, state)

    assert state.buffered == []
    assert_receive ^notification
    assert_receive {:data, <<1, 2, 3>>}
  end

  test "Connect accepts @connect alias" do
    props = %{"app" => "live", "tcUrl" => "rtmp://localhost/live", "custom" => "value"}

    assert Connect.from_data(["@connect", 1, props]) == Connect.from_data(["connect", 1, props])
  end

  test "CreateStream accepts @createStream alias" do
    assert CreateStream.from_data(["@createStream", 2, :null]) ==
             CreateStream.from_data(["createStream", 2, :null])
  end

  test "DeleteStream accepts @deleteStream alias" do
    assert DeleteStream.from_data(["@deleteStream", 3, :null, 10]) ==
             DeleteStream.from_data(["deleteStream", 3, :null, 10])
  end

  test "FCPublish accepts @FCPublish alias" do
    assert FCPublish.from_data(["@FCPublish", 4, :null, "stream_key"]) ==
             FCPublish.from_data(["FCPublish", 4, :null, "stream_key"])
  end

  test "Publish accepts @publish alias with publish type" do
    assert Publish.from_data(["@publish", 5, :null, "stream_key", "live"]) ==
             Publish.from_data(["publish", 5, :null, "stream_key", "live"])
  end

  test "Publish accepts @publish alias without publish type" do
    assert Publish.from_data(["@publish", 6, :null, "stream_key"]) ==
             Publish.from_data(["publish", 6, :null, "stream_key"])
  end

  test "ReleaseStream accepts @releaseStream alias" do
    assert ReleaseStream.from_data(["@releaseStream", 7, :null, "stream_key"]) ==
             ReleaseStream.from_data(["releaseStream", 7, :null, "stream_key"])
  end

  test "AdditionalMedia accepts @additionalMedia alias" do
    props = %{"id" => "track-1", "media" => <<1, 2, 3>>}

    assert AdditionalMedia.from_data(["@additionalMedia", props]) ==
             AdditionalMedia.from_data(["additionalMedia", props])
  end

  test "Anonymous strips @ prefix" do
    props = %{"level" => "status"}

    assert Anonymous.from_data(["@onStatus", props]) ==
             Anonymous.from_data(["onStatus", props])
  end

  test "OnMetaData accepts @onMetaData alias" do
    props = %{"duration" => 12.0, "width" => 1920.0}

    assert OnMetaData.from_data(["@onMetaData", props]) ==
             OnMetaData.from_data(["onMetaData", props])
  end

  test "SetDataFrame accepts nested @onMetaData alias" do
    props = %{"duration" => 12.0, "width" => 1920.0}

    assert SetDataFrame.from_data(["@setDataFrame", "@onMetaData", props]) ==
             SetDataFrame.from_data(["@setDataFrame", "onMetaData", props])
  end

  test "SetDataFrame accepts nested @onExpectAdditionalMedia alias" do
    props = %{
      "additionalMedia" => %{"id" => "track-1"},
      "defaultMedia" => %{"id" => "track-0"},
      "processingIntents" => ["transcode"]
    }

    assert SetDataFrame.from_data(["@setDataFrame", "@onExpectAdditionalMedia", props]) ==
             SetDataFrame.from_data(["@setDataFrame", "onExpectAdditionalMedia", props])
  end

  test "OnExpectAdditionalMedia accepts nested @onExpectAdditionalMedia alias" do
    props = %{
      "additionalMedia" => %{"id" => "track-1"},
      "defaultMedia" => %{"id" => "track-0"},
      "processingIntents" => ["transcode"]
    }

    assert OnExpectAdditionalMedia.from_data(["@setDataFrame", "@onExpectAdditionalMedia", props]) ==
             OnExpectAdditionalMedia.from_data([
               "@setDataFrame",
               "onExpectAdditionalMedia",
               props
             ])
  end
end
