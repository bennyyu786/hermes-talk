"""Opt-in Desktop audio preview: local WebRTC to server-held Realtime WSS."""
from __future__ import annotations

import asyncio
import base64
from contextlib import suppress
from fractions import Fraction
import hashlib
import importlib.util
import ipaddress
import json
import secrets
import time

import talk_config

TICKET_TTL = 25
MAX_TICKETS = 16
MAX_PEERS = 2
MAX_PCM = 24_000 * 2 * 30
SAMPLES = 480
SESSION_TTL = 1800

_tickets = {}
_peers = {}
_negotiating = 0


class PreviewError(Exception):
    pass


def enabled():
    return (talk_config._talk_env_get("TALK_LOCAL_DESKTOP_PREVIEW") == "1"
            and talk_config.talk_provider() == "local")


def settings():
    if not enabled():
        raise PreviewError("Desktop OpenLiveKit preview is disabled")
    if importlib.util.find_spec("aiortc") is None or importlib.util.find_spec("av") is None:
        raise PreviewError("Desktop OpenLiveKit preview requires the live audio dependencies")
    url, key = talk_config.talk_local_url(), talk_config.resolve_local_key()
    if not key:
        raise PreviewError("Desktop OpenLiveKit needs the profile's TALK_LOCAL_API_KEY")
    return url, key, talk_config.talk_local_model()


def scope():
    url, key, model = settings()
    return hashlib.sha256(json.dumps([url, key, model]).encode()).digest()


def issue():
    current = time.monotonic()
    for key, record in list(_tickets.items()):
        if record[0] < current:
            _tickets.pop(key, None)
    if len(_tickets) >= MAX_TICKETS:
        raise PreviewError("Too many pending Desktop voice sessions")
    ticket = secrets.token_urlsafe(24)
    _tickets[ticket] = (current + TICKET_TTL, scope())
    return {"ok": True, "voiceMode": "native", "transport": "local-realtime",
            "previewTicket": ticket, "model": talk_config.talk_local_model()}


async def stop(peer_id):
    if not isinstance(peer_id, str):
        return False
    record = _peers.get(peer_id)
    if not record or not secrets.compare_digest(record[0], scope()):
        return False
    await record[1]()
    return True


async def answer(ticket, sdp):
    global _negotiating
    if not isinstance(ticket, str) or len(ticket) > 128:
        raise PreviewError("Invalid Desktop voice ticket")
    if not isinstance(sdp, str) or not 50 <= len(sdp) <= 32000:
        raise PreviewError("Invalid Desktop voice offer")
    # Voice only: no incoming video or arbitrary number of transceivers.
    media = [line for line in sdp.splitlines() if line.startswith("m=")]
    if (len(media) != 2 or sum(m.startswith("m=audio ") for m in media) != 1
            or sum(m.startswith("m=application ") for m in media) != 1):
        raise PreviewError("Expected one audio track and one events channel")
    identity = scope()
    record = _tickets.get(ticket)
    if not record or record[0] < time.monotonic() or not secrets.compare_digest(record[1], identity):
        raise PreviewError("Desktop voice ticket expired or belongs to another profile")
    if _negotiating + len(_peers) >= MAX_PEERS:
        raise PreviewError("Desktop voice preview is busy")
    _tickets.pop(ticket)
    _negotiating += 1
    try:
        return await _answer(sdp, identity)
    finally:
        _negotiating -= 1


async def _local_candidates(sdp):
    """Only resolve browser mDNS candidates that lead back to this machine."""
    from aioice.ice import get_host_addresses
    from aioice import mdns

    def ip(raw):
        try:
            return ipaddress.ip_address(raw)
        except ValueError:
            return None

    own = {ip(a) for a in get_host_addresses(True, True)}
    own.update({ip("127.0.0.1"), ip("::1")})
    own.discard(None)
    resolver = None
    lines, count = [], 0
    try:
        for line in sdp.splitlines():
            if not line.startswith("a=candidate:"):
                if not line.startswith("a=remote-candidates:"):
                    lines.append(line)
                continue
            parts = line.split()
            if len(parts) < 8 or parts[2].lower() != "udp" or parts[6:8] != ["typ", "host"]:
                continue
            if not parts[5].isdigit() or not 1024 <= int(parts[5]) <= 65535:
                continue
            address = parts[4]
            parsed = ip(address)
            if parsed is None and address.lower().endswith(".local"):
                if resolver is None:
                    resolver = await mdns.create_mdns_protocol()
                resolved = await resolver.resolve(address, timeout=0.9)
                parsed = ip(resolved) if resolved else None
            if parsed not in own:
                continue
            parts[4] = str(parsed)
            lines.append(" ".join(parts[:8]))
            count += 1
        if count == 0:
            raise PreviewError("No local Desktop audio candidate was available")
        return "\r\n".join(lines) + "\r\n"
    finally:
        if resolver is not None:
            await resolver.close()


async def _answer(sdp, identity):
    from aiohttp import ClientSession, ClientTimeout, WSMsgType
    from aiortc import RTCConfiguration, RTCPeerConnection, RTCSessionDescription, MediaStreamTrack
    from aiortc.mediastreams import MediaStreamError
    from av import AudioFrame, AudioResampler
    from yarl import URL

    sdp = await _local_candidates(sdp)
    url, key, model = settings()
    peer_id = secrets.token_urlsafe(24)
    pc = RTCPeerConnection(RTCConfiguration(iceServers=[]))
    http = ClientSession(timeout=ClientTimeout(total=12))
    jobs = set()
    pcm = bytearray()
    stopped = False
    channel_open = asyncio.Event()
    ws = None

    class Playout(MediaStreamTrack):
        kind = "audio"

        def __init__(self):
            super().__init__()
            self.pts = 0
            self.next_tick = None

        async def recv(self):
            if self.readyState != "live":
                raise MediaStreamError
            now = asyncio.get_running_loop().time()
            if self.next_tick is not None:
                await asyncio.sleep(max(0, self.next_tick - now))
            self.next_tick = asyncio.get_running_loop().time() + 0.02
            size = SAMPLES * 2
            chunk = bytes(pcm[:size])
            del pcm[:size]
            frame = AudioFrame(format="s16", layout="mono", samples=SAMPLES)
            frame.planes[0].update(chunk.ljust(size, b"\0"))
            frame.sample_rate = 24_000
            frame.pts, frame.time_base = self.pts, Fraction(1, 24_000)
            self.pts += SAMPLES
            return frame

    async def close():
        nonlocal stopped
        if stopped:
            return
        stopped = True
        _peers.pop(peer_id, None)
        pcm.clear()
        others = [j for j in jobs if j is not asyncio.current_task()]
        for job in others:
            job.cancel()
        if others:
            await asyncio.gather(*others, return_exceptions=True)
        try:
            if ws is not None:
                with suppress(Exception):
                    await asyncio.wait_for(ws.close(), 2)
        finally:
            await http.close()
            await pc.close()

    def background(coro):
        task = asyncio.create_task(coro)
        jobs.add(task)

        def finished(job):
            jobs.discard(job)
            if not job.cancelled() and job.exception() is not None and not stopped:
                asyncio.create_task(close())

        task.add_done_callback(finished)

    async def lifetime():
        try:
            await asyncio.wait_for(channel_open.wait(), 12)
            await asyncio.sleep(SESSION_TTL)
        finally:
            await close()

    @pc.on("connectionstatechange")
    async def changed():
        if pc.connectionState in {"closed", "failed"}:
            await close()

    @pc.on("track")
    def track_received(track):
        async def input_audio():
            try:
                resample = AudioResampler(format="s16", layout="mono", rate=24000)
                await asyncio.wait_for(channel_open.wait(), 12)
                while not stopped:
                    frame = await track.recv()
                    for packet in resample.resample(frame):
                        data = bytes(packet.planes[0])[:packet.samples * 2]
                        await ws.send_json({"type": "input_audio_buffer.append",
                                            "audio": base64.b64encode(data).decode("ascii")})
            except MediaStreamError:
                await close()
        if track.kind == "audio":
            background(input_audio())

    @pc.on("datachannel")
    def channel_received(channel):
        if channel.label != "oai-events":
            channel.close()
            return

        async def receive():
            try:
                async for message in ws:
                    if message.type != WSMsgType.TEXT:
                        continue
                    event = json.loads(message.data)
                    kind = event.get("type")
                    if kind == "response.output_audio.delta":
                        chunk = base64.b64decode(event.get("delta", ""), validate=True)
                        if len(chunk) % 2 or len(pcm) + len(chunk) > MAX_PCM:
                            raise PreviewError("Desktop playback buffer limit")
                        pcm.extend(chunk)
                    else:
                        if kind == "input_audio_buffer.speech_started" or (
                            kind == "response.done" and event.get("response", {}).get("status") != "completed"
                        ):
                            pcm.clear()
                        if channel.bufferedAmount > 262144:
                            raise PreviewError("Desktop event buffer limit")
                        channel.send(message.data)
            finally:
                await close()

        def opened():
            if channel_open.is_set():
                channel.close()
                return
            channel_open.set()
            background(receive())

        channel.on("open", opened)
        channel.on("close", lambda: background(close()))
        if channel.readyState == "open":
            opened()

        @channel.on("message")
        def browser_event(raw):
            # Preview is conversational only: no tools, task bridge or client
            # instructions mutation. Never allow an endpoint or key override.
            if not isinstance(raw, str) or len(raw) > 32000 or len(jobs) >= 16:
                return
            try:
                event = json.loads(raw)
                kind = event.get("type")
                if kind == "response.cancel":
                    pcm.clear()
                elif kind not in {"conversation.item.create", "response.create", "conversation.item.truncate"}:
                    return
                if kind == "conversation.item.create":
                    item = event.get("item", {})
                    if item.get("role") != "user" or item.get("type") != "message":
                        return
                if kind == "response.create":
                    event = {"type": "response.create"}
                background(ws.send_json(event))
            except (ValueError, TypeError, AttributeError):
                return

    try:
        query = URL(url).with_query(model=model)
        ws = await http.ws_connect(query, headers={"Authorization": "Bearer " + key},
                                   max_msg_size=262144, heartbeat=25)
        # Send owner-scoped defaults before accepting any client audio.
        await ws.send_json({"type": "session.update", "session": {
            "instructions": "Respond briefly in the language the user is speaking.",
            "audio": {"input": {"format": {"type": "audio/pcm", "rate": 24000},
                "turn_detection": {"type": "server_vad", "create_response": True, "interrupt_response": True}}},
            "tools": [], "tool_choice": "none"}})
        await pc.setRemoteDescription(RTCSessionDescription(sdp=sdp, type="offer"))
        pc.addTrack(Playout())
        await pc.setLocalDescription(await pc.createAnswer())
        _peers[peer_id] = (identity, close)
        background(lifetime())
        return {"sdp": pc.localDescription.sdp, "previewPeer": peer_id}
    except BaseException:
        await close()
        raise
