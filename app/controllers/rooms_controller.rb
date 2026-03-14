class RoomsController < ApplicationController
  def index
    # Lobby — user picks a room name to join
  end

  def show
    @room = params[:id]
    # Generate a random ID for this browser session.
    # This is passed to the WebRTC Stimulus controller and used as the
    # "from" field in all signaling messages so peers can identify each other.
    @user_id = SecureRandom.uuid
  end

  # POST /rooms/:id/invite_bot
  # Spawns a Ruby audio bot that joins the room as a WebRTC peer.
  def invite_bot
    room = params[:id]
    audio_file = Rails.root.join("storage", "audio", "melody.wav")
    cable_url = "ws://localhost:3000/cable"

    # Spawn the Ruby bot as a detached background process
    bot_script = Rails.root.join("script", "audio_bot.rb")
    pid = spawn(
      RbConfig.ruby, bot_script.to_s,
      "--room", room,
      "--url", cable_url,
      "--audio", audio_file.to_s,
      [:out, :err] => [Rails.root.join("log", "audio_bot.log").to_s, "a"]
    )
    Process.detach(pid)

    Rails.logger.info "[AudioBot] Spawned Ruby bot PID=#{pid} for room=#{room}"

    respond_to do |format|
      format.html { redirect_to room_path(room), notice: "Audio bot is joining the room..." }
      format.json { render json: { status: "ok", pid: pid } }
    end
  end
end
