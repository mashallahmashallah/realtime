#!/usr/bin/env ruby
# frozen_string_literal: true

#
# Rails Audio Bot (Ruby + libdatachannel FFI)
#
# Joins a WebRTC room via ActionCable signaling and streams audio from a WAV file.
# Uses libdatachannel's C API via Ruby FFI for the WebRTC peer connection,
# and libdatachannel's built-in WebSocket client for ActionCable signaling.
#
# Usage:
#   ruby script/audio_bot.rb --room ROOM_NAME --url ws://localhost:3000/cable \
#        --audio storage/audio/melody.wav
#

require "json"
require "optparse"
require "securerandom"
require_relative "../lib/datachannel/ffi"

DC = DataChannel::FFI

LOG_PREFIX = "[AudioBot]"

def log(level, msg)
  ts = Time.now.strftime("%H:%M:%S.%L")
  $stderr.puts "#{LOG_PREFIX} #{ts} #{level.upcase} #{msg}"
end

# ──────────────────────────────────────────────────────────────────────────────
# WAV reader — extracts raw PCM samples from a WAV file
# ──────────────────────────────────────────────────────────────────────────────

class WavReader
  attr_reader :channels, :sample_rate, :bits_per_sample, :data

  def initialize(path)
    File.open(path, "rb") do |f|
      riff = f.read(4)
      raise "Not a RIFF file" unless riff == "RIFF"
      f.read(4) # file size
      wave = f.read(4)
      raise "Not a WAVE file" unless wave == "WAVE"

      @data = nil
      # Parse chunks
      until f.eof?
        chunk_id = f.read(4)
        break unless chunk_id && chunk_id.size == 4
        chunk_size = f.read(4).unpack1("V")

        case chunk_id
        when "fmt "
          fmt_data = f.read(chunk_size)
          audio_format = fmt_data[0..1].unpack1("v")
          raise "Not PCM format (got #{audio_format})" unless audio_format == 1
          @channels = fmt_data[2..3].unpack1("v")
          @sample_rate = fmt_data[4..7].unpack1("V")
          @bits_per_sample = fmt_data[14..15].unpack1("v")
        when "data"
          @data = f.read(chunk_size)
        else
          f.seek(chunk_size, IO::SEEK_CUR)
        end
      end
    end

    raise "No data chunk found" unless @data
    raise "Only 16-bit PCM supported" unless @bits_per_sample == 16
    log :info, "WAV: #{@channels}ch #{@sample_rate}Hz #{@bits_per_sample}bit, #{@data.size} bytes"
  end

  # Returns array of 16-bit signed integers (mono-mixed if stereo)
  def samples
    @samples ||= begin
      raw = @data.unpack("s<*")
      if @channels == 2
        raw.each_slice(2).map { |l, r| ((l + (r || 0)) / 2).clamp(-32768, 32767) }
      else
        raw
      end
    end
  end
end

# ──────────────────────────────────────────────────────────────────────────────
# PCM → mu-law encoder (ITU-T G.711)
# ──────────────────────────────────────────────────────────────────────────────

module MuLaw
  BIAS = 0x84
  CLIP = 32635

  # Encode a single 16-bit signed PCM sample to 8-bit mu-law
  def self.encode_sample(sample)
    sign = (sample >> 8) & 0x80
    sample = -sample if sign != 0
    sample = CLIP if sample > CLIP
    sample += BIAS

    exponent = 7
    exp_mask = 0x4000
    while (sample & exp_mask) == 0 && exponent > 0
      exponent -= 1
      exp_mask >>= 1
    end

    mantissa = (sample >> (exponent + 3)) & 0x0F
    mu_law_byte = ~(sign | (exponent << 4) | mantissa) & 0xFF
    mu_law_byte
  end

  # Encode array of 16-bit PCM samples to mu-law bytes
  def self.encode(samples)
    samples.map { |s| encode_sample(s) }.pack("C*")
  end
end

# ──────────────────────────────────────────────────────────────────────────────
# ActionCable protocol over libdatachannel WebSocket
# ──────────────────────────────────────────────────────────────────────────────

class ActionCableClient
  attr_reader :ws_id

  def initialize(url, on_message:)
    @url = url
    @on_message = on_message
    @identifier = nil
    @subscribed = false
    @connected = false
    @ws_id = nil

    # We need to keep references to prevent GC
    @callbacks = {}
  end

  def connect
    # Create WebSocket with actioncable-v1-json subprotocol
    protocols_ptr = ::FFI::MemoryPointer.new(:pointer, 1)
    proto_str = ::FFI::MemoryPointer.from_string("actioncable-v1-json")
    protocols_ptr.put_pointer(0, proto_str)

    config = DC::RtcWsConfiguration.new
    config[:protocols] = protocols_ptr
    config[:protocols_count] = 1
    config[:connection_timeout_ms] = 10_000
    config[:ping_interval_ms] = 30_000
    config[:max_outstanding_pings] = 3

    @ws_id = DC.rtcCreateWebSocketEx(@url, config)
    raise "Failed to create WebSocket (#{@ws_id})" if @ws_id < 0

    # Store references to prevent GC of FFI pointers
    @_proto_str = proto_str
    @_protocols_ptr = protocols_ptr

    setup_callbacks
    log :info, "WebSocket created (id=#{@ws_id}), connecting to #{@url}"
  end

  def subscribe(channel, params)
    @identifier = JSON.generate({ channel: channel }.merge(params))
    cmd = JSON.generate({ command: "subscribe", identifier: @identifier })
    send_text(cmd)
    log :info, "Subscribing to #{channel}"
  end

  def perform(action, data = {})
    payload = { action: action }.merge(data)
    cmd = JSON.generate({
      command: "message",
      identifier: @identifier,
      data: JSON.generate(payload)
    })
    send_text(cmd)
  end

  def close
    DC.rtcClose(@ws_id) if @ws_id
  end

  def connected?
    @connected
  end

  def subscribed?
    @subscribed
  end

  private

  def send_text(text)
    DC.rtcSendMessage(@ws_id, text, text.bytesize)
  end

  def setup_callbacks
    @callbacks[:open] = proc do |_id, _ptr|
      log :info, "WebSocket connected"
      @connected = true
    end

    @callbacks[:closed] = proc do |_id, _ptr|
      log :info, "WebSocket closed"
      @connected = false
    end

    @callbacks[:error] = proc do |_id, error, _ptr|
      log :error, "WebSocket error: #{error}"
    end

    @callbacks[:message] = proc do |_id, message, size, _ptr|
      begin
        # libdatachannel passes text messages with size >= 0
        text = if size >= 0
                 message.is_a?(String) ? message : message.read_string(size)
               else
                 message.is_a?(String) ? message : message.read_string
               end
        handle_message(text)
      rescue => e
        log :error, "Message handling error: #{e.message}"
      end
    end

    DC.rtcSetOpenCallback(@ws_id, @callbacks[:open])
    DC.rtcSetClosedCallback(@ws_id, @callbacks[:closed])
    DC.rtcSetErrorCallback(@ws_id, @callbacks[:error])
    DC.rtcSetMessageCallback(@ws_id, @callbacks[:message])
  end

  def handle_message(text)
    msg = JSON.parse(text)

    case msg["type"]
    when "welcome"
      log :info, "ActionCable: welcome received"
    when "ping"
      # ActionCable ping, ignore
    when "confirm_subscription"
      log :info, "ActionCable: subscribed"
      @subscribed = true
    when "reject_subscription"
      log :error, "ActionCable: subscription rejected"
    when "disconnect"
      log :warn, "ActionCable: disconnected (#{msg["reason"]})"
    else
      # Channel message
      if msg["message"]
        @on_message.call(msg["message"])
      end
    end
  rescue JSON::ParserError => e
    log :warn, "Failed to parse message: #{e.message}"
  end
end

# ──────────────────────────────────────────────────────────────────────────────
# Audio Bot — WebRTC peer connection + audio streaming
# ──────────────────────────────────────────────────────────────────────────────

class AudioBot
  SSRC = 42
  PAYLOAD_TYPE_PCMU = 0 # Standard PCMU payload type
  CLOCK_RATE = 8000     # G.711 uses 8kHz
  PTIME_MS = 20         # 20ms packets (standard for telephony)
  SAMPLES_PER_PACKET = CLOCK_RATE * PTIME_MS / 1000 # 160 samples per 20ms

  def initialize(room:, cable_url:, audio_path:, loop_audio: true)
    @room = room
    @cable_url = cable_url
    @audio_path = audio_path
    @loop_audio = loop_audio
    @user_id = "bot-#{SecureRandom.uuid}"
    @pc_id = nil
    @track_id = nil
    @peer_id = nil
    @running = true
    @track_open = false
    @streaming = false
    @callbacks = {} # prevent GC

    # Load and prepare audio
    @wav = WavReader.new(audio_path)
    prepare_audio
  end

  def run
    log :info, "Bot ID: #{@user_id}"
    log :info, "Room: #{@room}"
    log :info, "Audio: #{@audio_path} (#{@mulaw_samples.size} mu-law frames of #{PTIME_MS}ms)"

    DC.rtcInitLogger(:warning, nil)

    @cable = ActionCableClient.new(@cable_url, on_message: method(:handle_signal))
    @cable.connect

    # Wait for WebSocket connection
    deadline = Time.now + 10
    sleep 0.05 until @cable.connected? || Time.now > deadline
    unless @cable.connected?
      log :error, "Failed to connect to ActionCable"
      return
    end

    # Subscribe to signaling channel
    @cable.subscribe("SignalingChannel", room: @room, user_id: @user_id)

    deadline = Time.now + 5
    sleep 0.05 until @cable.subscribed? || Time.now > deadline
    unless @cable.subscribed?
      log :error, "Failed to subscribe to SignalingChannel"
      return
    end

    # Announce our presence
    @cable.perform("announce")
    log :info, "Announced presence in room"

    # Main loop — keep alive and handle signals
    while @running
      sleep 0.1
    end
  rescue Interrupt
    log :info, "Interrupted, shutting down..."
  ensure
    cleanup
  end

  private

  # Resample audio to 8kHz mono and encode to mu-law, split into packets
  def prepare_audio
    samples = @wav.samples

    # Resample from source rate to 8kHz
    if @wav.sample_rate != CLOCK_RATE
      ratio = CLOCK_RATE.to_f / @wav.sample_rate
      resampled_count = (samples.size * ratio).to_i
      resampled = Array.new(resampled_count) do |i|
        src_idx = (i / ratio).to_i
        src_idx = samples.size - 1 if src_idx >= samples.size
        samples[src_idx]
      end
      samples = resampled
    end

    # Split into frames and encode each to mu-law
    @mulaw_samples = samples.each_slice(SAMPLES_PER_PACKET).map do |frame|
      # Pad last frame if needed
      frame += [0] * (SAMPLES_PER_PACKET - frame.size) if frame.size < SAMPLES_PER_PACKET
      MuLaw.encode(frame)
    end

    log :info, "Prepared #{@mulaw_samples.size} audio frames (#{@mulaw_samples.size * PTIME_MS}ms total)"
  end

  def handle_signal(data)
    msg_type = data["type"]
    from_id = data["from"]

    # Ignore our own messages
    return if from_id == @user_id

    # Ignore messages directed to someone else
    to_id = data["to"]
    return if to_id && to_id != @user_id

    log :info, "Signal: #{msg_type} from #{(from_id || "?")[0..7]}"

    case msg_type
    when "user_joined"
      @peer_id = from_id
      create_offer(from_id)
    when "offer"
      @peer_id = from_id
      handle_offer(data)
    when "answer"
      handle_answer(data)
    when "ice_candidate"
      handle_ice_candidate(data)
    when "user_left"
      if from_id == @peer_id
        log :info, "Peer left, cleaning up peer connection"
        cleanup_pc
      end
    end
  rescue => e
    log :error, "Signal handling error: #{e.message}\n#{e.backtrace.first(3).join("\n")}"
  end

  def build_pc
    cleanup_pc if @pc_id

    config = DC::RtcConfiguration.new
    # Set up STUN servers
    stun1 = ::FFI::MemoryPointer.from_string("stun:stun.l.google.com:19302")
    stun2 = ::FFI::MemoryPointer.from_string("stun:stun1.l.google.com:19302")
    servers = ::FFI::MemoryPointer.new(:pointer, 2)
    servers.put_pointer(0, stun1)
    servers.put_pointer(8, stun2)

    config[:ice_servers] = servers
    config[:ice_servers_count] = 2
    config[:disable_auto_negotiation] = true
    config[:force_media_transport] = true

    # Keep references
    @_stun1 = stun1
    @_stun2 = stun2
    @_servers = servers

    @pc_id = DC.rtcCreatePeerConnection(config)
    raise "Failed to create PeerConnection (#{@pc_id})" if @pc_id < 0
    log :info, "Created PeerConnection (id=#{@pc_id})"

    setup_pc_callbacks
    @pc_id
  end

  def setup_pc_callbacks
    @callbacks[:description] = proc do |_pc, sdp, type, _ptr|
      begin
        sdp_str = sdp.is_a?(String) ? sdp : sdp.read_string
        type_str = type.is_a?(String) ? type : type.read_string
        log :info, "Local description ready (#{type_str})"

        @cable.perform("signal", {
          type: type_str,
          sdp: { type: type_str, sdp: sdp_str },
          to: @peer_id
        })
        log :info, "Sent #{type_str} to #{@peer_id[0..7]}"
      rescue => e
        log :error, "Description callback error: #{e.message}"
      end
    end

    @callbacks[:candidate] = proc do |_pc, cand, mid, _ptr|
      begin
        cand_str = cand.is_a?(String) ? cand : cand.read_string
        mid_str = mid.is_a?(String) ? mid : mid.read_string
        @cable.perform("signal", {
          type: "ice_candidate",
          candidate: { candidate: cand_str, sdpMid: mid_str },
          to: @peer_id
        })
      rescue => e
        log :error, "Candidate callback error: #{e.message}"
      end
    end

    @callbacks[:state_change] = proc do |_pc, state, _ptr|
      state_name = DC::RtcState[state] || state.to_s
      log :info, "Connection state: #{state_name}"
      if state == :connected || state == 2
        log :info, "WebRTC connected! Starting audio stream..."
        start_streaming unless @streaming
      elsif state == :failed || state == 4
        log :error, "Connection failed"
      elsif state == :closed || state == 5
        log :info, "Connection closed"
      end
    end

    @callbacks[:gathering] = proc do |_pc, state, _ptr|
      state_name = DC::RtcGatheringState[state] || state.to_s
      log :info, "ICE gathering state: #{state_name}"
    end

    DC.rtcSetLocalDescriptionCallback(@pc_id, @callbacks[:description])
    DC.rtcSetLocalCandidateCallback(@pc_id, @callbacks[:candidate])
    DC.rtcSetStateChangeCallback(@pc_id, @callbacks[:state_change])
    DC.rtcSetGatheringStateChangeCallback(@pc_id, @callbacks[:gathering])
  end

  def add_audio_track
    # Add audio track via rtcAddTrackEx with structured init
    track_init = DC::RtcTrackInit.new
    track_init[:direction] = 1 # sendonly
    track_init[:codec] = 129   # PCMU
    track_init[:payload_type] = PAYLOAD_TYPE_PCMU
    track_init[:ssrc] = SSRC

    # String fields need FFI::MemoryPointer — keep references to prevent GC
    @_track_mid = ::FFI::MemoryPointer.from_string("audio")
    @_track_name = ::FFI::MemoryPointer.from_string("audio-bot")
    @_track_msid = ::FFI::MemoryPointer.from_string("bot-stream audio-bot")
    @_track_tid = ::FFI::MemoryPointer.from_string("audio-bot")

    track_init[:mid] = @_track_mid
    track_init[:name] = @_track_name
    track_init[:msid] = @_track_msid
    track_init[:track_id] = @_track_tid

    @track_id = DC.rtcAddTrackEx(@pc_id, track_init)
    if @track_id < 0
      log :error, "Failed to add track (#{@track_id})"
      return
    end
    log :info, "Added audio track (id=#{@track_id})"

    # Set up PCMU packetizer
    @_pkt_cname = ::FFI::MemoryPointer.from_string("audio-bot")
    pkt_init = DC::RtcPacketizerInit.new
    pkt_init[:ssrc] = SSRC
    pkt_init[:cname] = @_pkt_cname
    pkt_init[:payload_type] = PAYLOAD_TYPE_PCMU
    pkt_init[:clock_rate] = CLOCK_RATE
    pkt_init[:sequence_number] = 0
    pkt_init[:timestamp] = 0

    ret = DC.rtcSetPCMUPacketizer(@track_id, pkt_init)
    log :info, "PCMU packetizer set (ret=#{ret})"

    # Chain RTCP handlers
    DC.rtcChainRtcpSrReporter(@track_id)
    DC.rtcChainRtcpNackResponder(@track_id, 512)

    # Track open/close callbacks
    @callbacks[:track_open] = proc do |_id, _ptr|
      log :info, "Audio track opened"
      @track_open = true
    end

    @callbacks[:track_closed] = proc do |_id, _ptr|
      log :info, "Audio track closed"
      @track_open = false
      @streaming = false
    end

    @callbacks[:track_error] = proc do |_id, error, _ptr|
      error_str = error.is_a?(String) ? error : error.read_string
      log :error, "Track error: #{error_str}"
    end

    DC.rtcSetOpenCallback(@track_id, @callbacks[:track_open])
    DC.rtcSetClosedCallback(@track_id, @callbacks[:track_closed])
    DC.rtcSetErrorCallback(@track_id, @callbacks[:track_error])
  end

  def create_offer(peer_id)
    log :info, "Creating offer for #{peer_id[0..7]}"
    build_pc
    add_audio_track

    # Setting local description with "offer" type triggers offer creation
    ret = DC.rtcSetLocalDescription(@pc_id, "offer")
    log :info, "SetLocalDescription(offer) ret=#{ret}"
  end

  def handle_offer(data)
    log :info, "Handling offer from #{data["from"][0..7]}"
    build_pc
    add_audio_track

    sdp = data["sdp"]["sdp"]
    sdp_type = data["sdp"]["type"]

    ret = DC.rtcSetRemoteDescription(@pc_id, sdp, sdp_type)
    log :info, "SetRemoteDescription ret=#{ret}"

    # Setting local description with "answer" type triggers answer creation
    ret = DC.rtcSetLocalDescription(@pc_id, "answer")
    log :info, "SetLocalDescription(answer) ret=#{ret}"
  end

  def handle_answer(data)
    unless @pc_id
      log :warn, "No peer connection for answer"
      return
    end
    log :info, "Handling answer from #{data["from"][0..7]}"
    sdp = data["sdp"]["sdp"]
    sdp_type = data["sdp"]["type"]
    ret = DC.rtcSetRemoteDescription(@pc_id, sdp, sdp_type)
    log :info, "SetRemoteDescription(answer) ret=#{ret}"
  end

  def handle_ice_candidate(data)
    unless @pc_id
      log :warn, "No peer connection for ICE candidate"
      return
    end

    candidate = data["candidate"]
    return unless candidate

    cand_str = candidate["candidate"]
    return if !cand_str || cand_str.empty?

    mid = candidate["sdpMid"] || ""
    ret = DC.rtcAddRemoteCandidate(@pc_id, cand_str, mid)
    log :info, "Added ICE candidate (ret=#{ret})"
  end

  def start_streaming
    return if @streaming
    @streaming = true

    Thread.new do
      log :info, "Audio streaming thread started"

      # Wait for track to open
      deadline = Time.now + 5
      sleep 0.05 until @track_open || Time.now > deadline
      unless @track_open
        log :warn, "Track did not open, trying to send anyway"
      end

      frame_idx = 0
      interval = PTIME_MS / 1000.0

      while @streaming && @running
        frame = @mulaw_samples[frame_idx]
        break unless frame

        if @track_id && (@track_open || DC.rtcIsOpen(@track_id))
          # Send the mu-law frame as an RTP payload via the packetizer
          buf = ::FFI::MemoryPointer.new(:char, frame.bytesize)
          buf.put_bytes(0, frame)
          ret = DC.rtcSendMessage(@track_id, buf, frame.bytesize)
          if ret < 0 && frame_idx % 100 == 0
            log :warn, "Send failed (ret=#{ret}) at frame #{frame_idx}"
          end
        end

        frame_idx += 1
        if frame_idx >= @mulaw_samples.size
          if @loop_audio
            frame_idx = 0
            log :info, "Audio loop restart"
          else
            break
          end
        end

        sleep interval
      end

      log :info, "Audio streaming thread ended"
      @streaming = false
    rescue => e
      log :error, "Streaming error: #{e.message}\n#{e.backtrace.first(3).join("\n")}"
      @streaming = false
    end
  end

  def cleanup_pc
    @streaming = false
    @track_open = false

    if @track_id
      DC.rtcDeleteTrack(@track_id) rescue nil
      @track_id = nil
    end

    if @pc_id
      DC.rtcClosePeerConnection(@pc_id) rescue nil
      DC.rtcDeletePeerConnection(@pc_id) rescue nil
      @pc_id = nil
    end

    @peer_id = nil
  end

  def cleanup
    @running = false
    cleanup_pc
    @cable&.close
    log :info, "Cleaned up"
  end
end

# ──────────────────────────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────────────────────────

if __FILE__ == $0
  options = {
    room: nil,
    url: "ws://localhost:3000/cable",
    audio: "storage/audio/melody.wav",
    loop: true
  }

  OptionParser.new do |opts|
    opts.banner = "Usage: ruby script/audio_bot.rb [options]"
    opts.on("--room ROOM", "Room name to join") { |r| options[:room] = r }
    opts.on("--url URL", "ActionCable WebSocket URL") { |u| options[:url] = u }
    opts.on("--audio FILE", "Audio file to stream") { |a| options[:audio] = a }
    opts.on("--no-loop", "Don't loop the audio") { options[:loop] = false }
  end.parse!

  unless options[:room]
    $stderr.puts "Error: --room is required"
    exit 1
  end

  audio_path = File.expand_path(options[:audio])
  unless File.exist?(audio_path)
    $stderr.puts "Error: Audio file not found: #{audio_path}"
    exit 1
  end

  bot = AudioBot.new(
    room: options[:room],
    cable_url: options[:url],
    audio_path: audio_path,
    loop_audio: options[:loop]
  )

  bot.run
end
