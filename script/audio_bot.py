#!/usr/bin/env python3
"""
Rails Audio Bot — joins a WebRTC room via ActionCable signaling and streams audio.

This script acts as a server-side WebRTC peer. It:
1. Connects to the Rails ActionCable WebSocket
2. Subscribes to the SignalingChannel for the given room
3. Negotiates a WebRTC peer connection using aiortc
4. Streams audio from a WAV file into the call

Usage:
    python3 script/audio_bot.py --room ROOM_NAME --url ws://localhost:3000/cable --audio storage/audio/melody.wav
"""

import argparse
import asyncio
import json
import logging
import os
import sys
import uuid

import websockets
from aiortc import RTCPeerConnection, RTCSessionDescription, RTCIceCandidate
from aiortc.contrib.media import MediaPlayer

logging.basicConfig(level=logging.INFO, format="[AudioBot] %(levelname)s %(message)s")
log = logging.getLogger("audio_bot")


class ActionCableClient:
    """Minimal ActionCable WebSocket protocol client."""

    def __init__(self, url):
        self.url = url
        self.ws = None
        self.identifier = None
        self._subscribed = asyncio.Event()
        self._message_queue = asyncio.Queue()

    async def connect(self):
        self.ws = await websockets.connect(
            self.url,
            subprotocols=["actioncable-v1-json"],
            additional_headers={"Origin": self.url.replace("ws://", "http://").replace("wss://", "https://").rsplit("/cable", 1)[0]},
        )
        # Wait for welcome message
        raw = await self.ws.recv()
        msg = json.loads(raw)
        if msg.get("type") != "welcome":
            raise RuntimeError(f"Expected welcome, got: {msg}")
        log.info("ActionCable: welcome received")

    async def subscribe(self, channel, params):
        """Subscribe to an ActionCable channel with given params."""
        self.identifier = json.dumps({"channel": channel, **params}, separators=(",", ":"))
        subscribe_cmd = json.dumps({
            "command": "subscribe",
            "identifier": self.identifier,
        })
        await self.ws.send(subscribe_cmd)

        # Wait for subscription confirmation
        while True:
            raw = await self.ws.recv()
            msg = json.loads(raw)
            if msg.get("type") == "confirm_subscription":
                log.info("ActionCable: subscribed to %s", channel)
                self._subscribed.set()
                return
            elif msg.get("type") == "reject_subscription":
                raise RuntimeError(f"Subscription rejected: {msg}")
            elif msg.get("type") == "ping":
                continue
            else:
                # Queue any messages that arrive during subscription
                if msg.get("message"):
                    await self._message_queue.put(msg["message"])

    async def perform(self, action, data=None):
        """Perform an action on the subscribed channel."""
        payload = {"action": action}
        if data:
            payload.update(data)
        cmd = json.dumps({
            "command": "message",
            "identifier": self.identifier,
            "data": json.dumps(payload),
        })
        await self.ws.send(cmd)

    async def receive(self):
        """Receive the next channel message, filtering out pings."""
        # Check queued messages first
        if not self._message_queue.empty():
            return await self._message_queue.get()

        while True:
            raw = await self.ws.recv()
            msg = json.loads(raw)
            if msg.get("type") == "ping":
                continue
            if msg.get("type") == "disconnect":
                raise RuntimeError(f"Disconnected: {msg.get('reason')}")
            if "message" in msg:
                return msg["message"]

    async def close(self):
        if self.ws:
            await self.ws.close()


class AudioBot:
    """WebRTC bot that joins a room and streams audio."""

    def __init__(self, room, cable_url, audio_path, loop_audio=True):
        self.room = room
        self.cable_url = cable_url
        self.audio_path = audio_path
        self.loop_audio = loop_audio
        self.user_id = f"bot-{uuid.uuid4()}"
        self.cable = ActionCableClient(cable_url)
        self.pc = None
        self.peer_id = None  # The human peer we're connected to
        self._done = asyncio.Event()

    async def run(self):
        """Main entry point — connect, subscribe, negotiate, stream."""
        log.info("Bot ID: %s", self.user_id)
        log.info("Room: %s", self.room)
        log.info("Audio: %s", self.audio_path)

        # Connect to ActionCable
        await self.cable.connect()
        await self.cable.subscribe("SignalingChannel", {
            "room": self.room,
            "user_id": self.user_id,
        })

        # Announce ourselves
        await self.cable.perform("announce")
        log.info("Announced presence in room")

        # Listen for signaling messages
        try:
            while not self._done.is_set():
                try:
                    msg = await asyncio.wait_for(self.cable.receive(), timeout=1.0)
                    await self.handle_signal(msg)
                except asyncio.TimeoutError:
                    continue
        except Exception as e:
            log.error("Error in message loop: %s", e)
        finally:
            await self.cleanup()

    async def handle_signal(self, data):
        """Route incoming signaling messages."""
        msg_type = data.get("type")
        from_id = data.get("from")

        # Ignore our own messages
        if from_id == self.user_id:
            return

        # Ignore messages directed to someone else
        to_id = data.get("to")
        if to_id and to_id != self.user_id:
            return

        log.info("Signal: %s from %s", msg_type, from_id[:8] if from_id else "?")

        if msg_type == "user_joined":
            # A human peer joined — create an offer
            self.peer_id = from_id
            await self.create_offer(from_id)

        elif msg_type == "offer":
            # We received an offer — create an answer
            self.peer_id = from_id
            await self.handle_offer(data)

        elif msg_type == "answer":
            await self.handle_answer(data)

        elif msg_type == "ice_candidate":
            await self.handle_ice_candidate(data)

        elif msg_type == "user_left":
            if from_id == self.peer_id:
                log.info("Peer left, cleaning up")
                await self.cleanup_pc()

    def _create_media_player(self):
        """Create a media player for the audio file."""
        options = {}
        if self.loop_audio:
            options["loop"] = True
        return MediaPlayer(self.audio_path, options=options)

    def _build_pc(self):
        """Create a new RTCPeerConnection with event handlers."""
        if self.pc:
            asyncio.ensure_future(self.pc.close())

        pc = RTCPeerConnection()

        @pc.on("connectionstatechange")
        async def on_state_change():
            log.info("Connection state: %s", pc.connectionState)
            if pc.connectionState == "connected":
                log.info("WebRTC connected! Streaming audio...")
            elif pc.connectionState in ("failed", "closed"):
                log.info("Connection %s", pc.connectionState)

        @pc.on("icecandidate")
        async def on_ice_candidate(candidate):
            if candidate:
                log.info("Sending ICE candidate")
                await self.cable.perform("signal", {
                    "type": "ice_candidate",
                    "candidate": {
                        "candidate": candidate.candidate,
                        "sdpMid": candidate.sdpMid,
                        "sdpMLineIndex": candidate.sdpMLineIndex,
                    },
                    "to": self.peer_id,
                })

        @pc.on("track")
        async def on_track(track):
            log.info("Received remote track: %s", track.kind)
            # We don't need to do anything with the remote track,
            # but we consume it to avoid backpressure
            @track.on("ended")
            async def on_ended():
                log.info("Remote track ended")

        self.pc = pc
        return pc

    def _add_audio_track(self, pc):
        """Add the audio file as a track to the peer connection."""
        player = self._create_media_player()
        if player.audio:
            pc.addTrack(player.audio)
            log.info("Added audio track from %s", self.audio_path)
        else:
            log.error("No audio track found in %s", self.audio_path)

    async def create_offer(self, peer_id):
        """Create an SDP offer and send it to the peer."""
        log.info("Creating offer for %s", peer_id[:8])
        pc = self._build_pc()
        self._add_audio_track(pc)

        offer = await pc.createOffer()
        await pc.setLocalDescription(offer)

        await self.cable.perform("signal", {
            "type": "offer",
            "sdp": {
                "type": pc.localDescription.type,
                "sdp": pc.localDescription.sdp,
            },
            "to": peer_id,
        })
        log.info("Offer sent to %s", peer_id[:8])

    async def handle_offer(self, data):
        """Handle an incoming SDP offer — create and send an answer."""
        log.info("Handling offer from %s", data["from"][:8])
        pc = self._build_pc()

        # Set remote description first (Unified Plan requirement)
        rd = RTCSessionDescription(sdp=data["sdp"]["sdp"], type=data["sdp"]["type"])
        await pc.setRemoteDescription(rd)

        # Add our audio track
        self._add_audio_track(pc)

        # Create and send answer
        answer = await pc.createAnswer()
        await pc.setLocalDescription(answer)

        await self.cable.perform("signal", {
            "type": "answer",
            "sdp": {
                "type": pc.localDescription.type,
                "sdp": pc.localDescription.sdp,
            },
            "to": data["from"],
        })
        log.info("Answer sent to %s", data["from"][:8])

    async def handle_answer(self, data):
        """Handle an incoming SDP answer."""
        if not self.pc:
            log.warning("No peer connection for answer")
            return
        log.info("Handling answer from %s", data["from"][:8])
        rd = RTCSessionDescription(sdp=data["sdp"]["sdp"], type=data["sdp"]["type"])
        await self.pc.setRemoteDescription(rd)

    async def handle_ice_candidate(self, data):
        """Handle an incoming ICE candidate."""
        if not self.pc:
            log.warning("No peer connection for ICE candidate")
            return

        candidate_data = data.get("candidate")
        if not candidate_data:
            return

        candidate_str = candidate_data.get("candidate", "")
        if not candidate_str:
            return

        # Parse the ICE candidate string for aiortc
        # aiortc expects the candidate without the "candidate:" prefix
        candidate = RTCIceCandidate(
            sdpMid=candidate_data.get("sdpMid"),
            sdpMLineIndex=candidate_data.get("sdpMLineIndex"),
            candidate=candidate_str,
        )
        await self.pc.addIceCandidate(candidate)
        log.info("Added ICE candidate from %s", data["from"][:8])

    async def cleanup_pc(self):
        """Close the current peer connection."""
        if self.pc:
            await self.pc.close()
            self.pc = None
        self.peer_id = None

    async def cleanup(self):
        """Clean up all resources."""
        await self.cleanup_pc()
        await self.cable.close()
        log.info("Cleaned up")


async def main():
    parser = argparse.ArgumentParser(description="Rails WebRTC Audio Bot")
    parser.add_argument("--room", required=True, help="Room name to join")
    parser.add_argument("--url", default="ws://localhost:3000/cable", help="ActionCable WebSocket URL")
    parser.add_argument("--audio", default="storage/audio/melody.wav", help="Audio file to stream")
    parser.add_argument("--no-loop", action="store_true", help="Don't loop the audio")
    args = parser.parse_args()

    audio_path = os.path.abspath(args.audio)
    if not os.path.exists(audio_path):
        log.error("Audio file not found: %s", audio_path)
        sys.exit(1)

    bot = AudioBot(
        room=args.room,
        cable_url=args.url,
        audio_path=audio_path,
        loop_audio=not args.no_loop,
    )

    try:
        await bot.run()
    except KeyboardInterrupt:
        log.info("Interrupted, shutting down...")
    except Exception as e:
        log.error("Fatal error: %s", e, exc_info=True)


if __name__ == "__main__":
    asyncio.run(main())
