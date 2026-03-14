require "ffi"

module DataChannel
  module FFI
    extend ::FFI::Library
    ffi_lib "datachannel"

    # Enums
    RtcState = enum(:new, 0, :connecting, 1, :connected, 2,
                    :disconnected, 3, :failed, 4, :closed, 5)

    RtcIceState = enum(:ice_new, 0, :ice_checking, 1, :ice_connected, 2,
                       :ice_completed, 3, :ice_failed, 4, :ice_disconnected, 5,
                       :ice_closed, 6)

    RtcGatheringState = enum(:gathering_new, 0, :gathering_inprogress, 1,
                             :gathering_complete, 2)

    RtcCodec = enum(:h264, 0, :vp8, 1, :vp9, 2, :h265, 3, :av1, 4,
                    :opus, 128, :pcmu, 129, :pcma, 130, :aac, 131, :g722, 132)

    RtcDirection = enum(:unknown, 0, :sendonly, 1, :recvonly, 2,
                        :sendrecv, 3, :inactive, 4)

    RtcLogLevel = enum(:none, 0, :fatal, 1, :error, 2, :warning, 3,
                       :info, 4, :debug, 5, :verbose, 6)

    # Callback typedefs
    callback :rtc_log_cb, [:int, :string], :void
    callback :rtc_description_cb, [:int, :string, :string, :pointer], :void
    callback :rtc_candidate_cb, [:int, :string, :string, :pointer], :void
    callback :rtc_state_change_cb, [:int, RtcState, :pointer], :void
    callback :rtc_ice_state_change_cb, [:int, RtcIceState, :pointer], :void
    callback :rtc_gathering_state_cb, [:int, RtcGatheringState, :pointer], :void
    callback :rtc_track_cb, [:int, :int, :pointer], :void
    callback :rtc_open_cb, [:int, :pointer], :void
    callback :rtc_closed_cb, [:int, :pointer], :void
    callback :rtc_error_cb, [:int, :string, :pointer], :void
    callback :rtc_message_cb, [:int, :string, :int, :pointer], :void
    callback :rtc_datachannel_cb, [:int, :int, :pointer], :void
    callback :rtc_ws_client_cb, [:int, :int, :pointer], :void

    # Structs
    class RtcConfiguration < ::FFI::Struct
      layout :ice_servers,           :pointer,
             :ice_servers_count,     :int,
             :proxy_server,          :pointer,
             :bind_address,          :pointer,
             :certificate_type,      :int,
             :ice_transport_policy,  :int,
             :enable_ice_tcp,        :bool,
             :enable_ice_udp_mux,    :bool,
             :disable_auto_negotiation, :bool,
             :force_media_transport, :bool,
             :port_range_begin,      :uint16,
             :port_range_end,        :uint16,
             :mtu,                   :int,
             :max_message_size,      :int
    end

    class RtcTrackInit < ::FFI::Struct
      layout :direction,   :int,
             :codec,       :int,
             :payload_type, :int,
             :ssrc,        :uint32,
             :mid,         :pointer,
             :name,        :pointer,
             :msid,        :pointer,
             :track_id,    :pointer,
             :profile,     :pointer
    end

    class RtcPacketizerInit < ::FFI::Struct
      layout :ssrc,              :uint32,
             :cname,             :pointer,
             :payload_type,      :uint8,
             :clock_rate,        :uint32,
             :sequence_number,   :uint16,
             :timestamp,         :uint32,
             :max_fragment_size, :uint16,
             :nal_separator,     :int,
             :obu_packetization, :int,
             :playout_delay_id,  :uint8,
             :playout_delay_min, :uint16,
             :playout_delay_max, :uint16,
             :color_space_id,    :uint8,
             :color_chroma_siting_horz, :uint8,
             :color_chroma_siting_vert, :uint8,
             :color_range,       :uint8,
             :color_primaries,   :uint8,
             :color_transfer,    :uint8,
             :color_matrix,      :uint8
    end

    class RtcWsConfiguration < ::FFI::Struct
      layout :disable_tls_verification, :bool,
             :proxy_server,             :pointer,
             :protocols,                :pointer,
             :protocols_count,          :int,
             :connection_timeout_ms,    :int,
             :ping_interval_ms,         :int,
             :max_outstanding_pings,    :int,
             :max_message_size,         :int
    end

    # Log
    attach_function :rtcInitLogger, [RtcLogLevel, :rtc_log_cb], :void

    # Global
    attach_function :rtcPreload, [], :void
    attach_function :rtcCleanup, [], :void

    # PeerConnection
    attach_function :rtcCreatePeerConnection, [RtcConfiguration.by_ref], :int
    attach_function :rtcClosePeerConnection, [:int], :int
    attach_function :rtcDeletePeerConnection, [:int], :int

    attach_function :rtcSetLocalDescriptionCallback, [:int, :rtc_description_cb], :int
    attach_function :rtcSetLocalCandidateCallback, [:int, :rtc_candidate_cb], :int
    attach_function :rtcSetStateChangeCallback, [:int, :rtc_state_change_cb], :int
    attach_function :rtcSetIceStateChangeCallback, [:int, :rtc_ice_state_change_cb], :int
    attach_function :rtcSetGatheringStateChangeCallback, [:int, :rtc_gathering_state_cb], :int
    attach_function :rtcSetTrackCallback, [:int, :rtc_track_cb], :int

    attach_function :rtcSetLocalDescription, [:int, :string], :int
    attach_function :rtcSetRemoteDescription, [:int, :string, :string], :int
    attach_function :rtcAddRemoteCandidate, [:int, :string, :string], :int

    attach_function :rtcGetLocalDescription, [:int, :pointer, :int], :int
    attach_function :rtcGetRemoteDescription, [:int, :pointer, :int], :int
    attach_function :rtcGetLocalDescriptionType, [:int, :pointer, :int], :int

    # Track
    attach_function :rtcAddTrack, [:int, :string], :int
    attach_function :rtcAddTrackEx, [:int, RtcTrackInit.by_ref], :int
    attach_function :rtcDeleteTrack, [:int], :int
    attach_function :rtcGetTrackDescription, [:int, :pointer, :int], :int

    # Common (DataChannel/Track/WebSocket)
    attach_function :rtcSetOpenCallback, [:int, :rtc_open_cb], :int
    attach_function :rtcSetClosedCallback, [:int, :rtc_closed_cb], :int
    attach_function :rtcSetErrorCallback, [:int, :rtc_error_cb], :int
    attach_function :rtcSetMessageCallback, [:int, :rtc_message_cb], :int
    attach_function :rtcSendMessage, [:int, :pointer, :int], :int
    attach_function :rtcClose, [:int], :int
    attach_function :rtcDelete, [:int], :int
    attach_function :rtcIsOpen, [:int], :bool
    attach_function :rtcIsClosed, [:int], :bool

    # Media
    attach_function :rtcSetOpusPacketizer, [:int, RtcPacketizerInit.by_ref], :int
    attach_function :rtcSetPCMUPacketizer, [:int, RtcPacketizerInit.by_ref], :int
    attach_function :rtcSetPCMAPacketizer, [:int, RtcPacketizerInit.by_ref], :int
    attach_function :rtcChainRtcpSrReporter, [:int], :int
    attach_function :rtcChainRtcpNackResponder, [:int, :uint], :int
    attach_function :rtcChainRtcpReceivingSession, [:int], :int
    attach_function :rtcGetCurrentTrackTimestamp, [:int, :pointer], :int
    attach_function :rtcSetTrackRtpTimestamp, [:int, :uint32], :int
    attach_function :rtcTransformSecondsToTimestamp, [:int, :double, :pointer], :int

    # WebSocket
    attach_function :rtcCreateWebSocket, [:string], :int
    attach_function :rtcCreateWebSocketEx, [:string, RtcWsConfiguration.by_ref], :int
    attach_function :rtcDeleteWebSocket, [:int], :int

    # User pointer
    attach_function :rtcSetUserPointer, [:int, :pointer], :void
    attach_function :rtcGetUserPointer, [:int], :pointer

    # Helper to read a string from a buffer-returning function
    def self.get_string(func, id, buf_size = 4096)
      buf = ::FFI::MemoryPointer.new(:char, buf_size)
      ret = send(func, id, buf, buf_size)
      return nil if ret < 0
      buf.read_string
    end
  end
end
