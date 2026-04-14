"""WeCom WebSocket Proxy: dual-gateway router for WeCom AI Bot.

Connects to the real WeCom WebSocket server, authenticates with bot
credentials, and exposes two local WebSocket servers — one for Hermes
Agent and one for OpenClaw.  Incoming messages are routed based on
per-user state (/hermes, /openclaw, /both, /whoami).

Usage:
    python3 wecom_proxy.py
"""

import asyncio
import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from enum import Enum
from pathlib import Path

try:
    import websockets
    from websockets.asyncio.server import serve as ws_serve
    from websockets.asyncio.client import connect as ws_connect
except ImportError:
    print("Missing dependency: pip3 install websockets", file=sys.stderr)
    sys.exit(1)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

APP_CMD_SUBSCRIBE = "aibot_subscribe"
APP_CMD_CALLBACK = "aibot_msg_callback"
APP_CMD_LEGACY_CALLBACK = "aibot_callback"
APP_CMD_EVENT_CALLBACK = "aibot_event_callback"
APP_CMD_SEND = "aibot_send_msg"
APP_CMD_RESPOND = "aibot_respond_msg"
APP_CMD_RESPOND_ALT = "aibot_response"  # OpenClaw variant
APP_CMD_PING = "ping"
APP_CMD_UPLOAD_INIT = "aibot_upload_media_init"
APP_CMD_UPLOAD_CHUNK = "aibot_upload_media_chunk"
APP_CMD_UPLOAD_FINISH = "aibot_upload_media_finish"

CALLBACK_CMDS = {APP_CMD_CALLBACK, APP_CMD_LEGACY_CALLBACK}
RESPOND_CMDS = {APP_CMD_RESPOND, APP_CMD_RESPOND_ALT}
UPLOAD_CMDS = {APP_CMD_UPLOAD_INIT, APP_CMD_UPLOAD_CHUNK, APP_CMD_UPLOAD_FINISH}
# Commands forwarded directly to real WeCom (gateway → upstream)
PASSTHROUGH_CMDS = UPLOAD_CMDS | {APP_CMD_SEND, "aibot_get_mcp_config"}

HEARTBEAT_INTERVAL = 30
RECONNECT_BACKOFF = [2, 5, 10, 30, 60]
MAX_MSG_LEN = 4000

log = logging.getLogger("wecom_proxy")

# ---------------------------------------------------------------------------
# Route enum & persistent state (mirrors HermesClaw)
# ---------------------------------------------------------------------------


class Route(str, Enum):
    HERMES = "hermes"
    OPENCLAW = "openclaw"
    BOTH = "both"


class State:
    """Per-user routing state, persisted to JSON."""

    def __init__(self, fp):
        self.fp = Path(fp)
        self.d = {}
        self.lock = threading.Lock()
        if self.fp.exists():
            try:
                self.d = json.loads(self.fp.read_text())
                log.info("Loaded %d route states", len(self.d))
            except Exception:
                pass

    def save(self):
        t = self.fp.with_suffix(".tmp")
        t.write_text(json.dumps(self.d, indent=2, ensure_ascii=False))
        t.replace(self.fp)

    def get(self, uid):
        with self.lock:
            if uid not in self.d:
                self.d[uid] = {"route": Route.HERMES.value, "status_shown": False}
            raw = self.d[uid].get("route", Route.HERMES.value)
            return Route(raw)

    def should_show_status(self, uid):
        with self.lock:
            if uid not in self.d:
                self.d[uid] = {"route": Route.HERMES.value, "status_shown": False}
            return not self.d[uid].get("status_shown", False)

    def mark_status_shown(self, uid):
        with self.lock:
            if uid not in self.d:
                self.d[uid] = {"route": Route.HERMES.value, "status_shown": True}
            else:
                self.d[uid]["status_shown"] = True
            self.save()

    def set(self, uid, route):
        with self.lock:
            status_shown = self.d.get(uid, {}).get("status_shown", False)
            self.d[uid] = {"route": route.value, "status_shown": status_shown}
            self.save()
            log.info("User %s -> %s", uid[:16], route.value)


# ---------------------------------------------------------------------------
# Slash commands
# ---------------------------------------------------------------------------


def route_label(r):
    if r == Route.HERMES:
        return "Hermes"
    if r == Route.OPENCLAW:
        return "OpenClaw"
    return "Hermes + OpenClaw"


def cmd(state, uid, text):
    """Process a slash command.  Returns reply text or None for passthrough."""
    c = text.strip().lower()
    if c == "/hermes":
        state.set(uid, Route.HERMES)
        return "已切换到 Hermes Agent"
    if c == "/openclaw":
        state.set(uid, Route.OPENCLAW)
        return "已切换到 OpenClaw"
    if c == "/both":
        state.set(uid, Route.BOTH)
        return "已切换到双引擎模式 (Hermes + OpenClaw)"
    if c == "/whoami":
        route = state.get(uid)
        return (
            f"HermesClaw WeCom 路由状态\n"
            f"当前路由: {route_label(route)}\n"
            f"/hermes - 仅 Hermes Agent\n"
            f"/openclaw - 仅 OpenClaw\n"
            f"/both - 双引擎同时回复\n"
            f"/whoami - 查看当前状态"
        )
    return None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def new_req_id(prefix="proxy"):
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def strip_mention(text):
    """Remove leading @mention from text (e.g. '@充电线 /hermes' → '/hermes')."""
    import re
    return re.sub(r"^@\S+\s*", "", text.strip())


def extract_text(body):
    """Extract plain text from a WeCom callback body."""
    msgtype = body.get("msgtype", "")
    if msgtype == "text":
        return (body.get("text") or {}).get("content", "")
    if msgtype == "voice":
        return (body.get("voice") or {}).get("content", "")
    if msgtype == "mixed":
        parts = []
        for item in (body.get("mixed") or {}).get("msg_item", []):
            if item.get("msgtype") == "text":
                parts.append((item.get("text") or {}).get("content", ""))
        return "\n".join(parts)
    return ""


def make_send_msg(chat_id, text, tag=None):
    """Build an aibot_send_msg payload."""
    content = f"{tag} {text}" if tag else text
    return {
        "cmd": APP_CMD_SEND,
        "headers": {"req_id": new_req_id("send")},
        "body": {
            "chatid": chat_id,
            "msgtype": "markdown",
            "markdown": {"content": content[:MAX_MSG_LEN]},
        },
    }


def make_subscribe_ack(req_id):
    """Build a fake subscribe success response."""
    return {
        "cmd": APP_CMD_SUBSCRIBE,
        "headers": {"req_id": req_id},
        "body": {},
        "errcode": 0,
        "errmsg": "",
    }


def make_ping_ack(req_id):
    return {"cmd": APP_CMD_PING, "headers": {"req_id": req_id}, "body": {}}


# ---------------------------------------------------------------------------
# Upstream: single connection to real WeCom
# ---------------------------------------------------------------------------


class Upstream:
    """Manages the WebSocket connection to the real WeCom server."""

    def __init__(self, ws_url, bot_id, secret):
        self.ws_url = ws_url
        self.bot_id = bot_id
        self.secret = secret
        self.ws = None
        self._lock = asyncio.Lock()

    async def connect(self):
        """Open and authenticate."""
        self.ws = await ws_connect(
            self.ws_url,
            ping_interval=None,  # we manage heartbeats ourselves
            close_timeout=10,
            max_size=50 * 1024 * 1024,
        )
        req_id = new_req_id("subscribe")
        await self.send({
            "cmd": APP_CMD_SUBSCRIBE,
            "headers": {"req_id": req_id},
            "body": {"bot_id": self.bot_id, "secret": self.secret},
        })
        # Wait for subscribe ack
        deadline = asyncio.get_event_loop().time() + 20
        while True:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                raise TimeoutError("WeCom subscribe timed out")
            raw = await asyncio.wait_for(self.ws.recv(), timeout=remaining)
            payload = json.loads(raw)
            if payload.get("cmd") == APP_CMD_PING:
                continue
            hdr_rid = (payload.get("headers") or {}).get("req_id", "")
            if hdr_rid == req_id:
                ec = payload.get("errcode", 0)
                if ec not in (0, None):
                    raise RuntimeError(
                        f"WeCom auth failed: {payload.get('errmsg')} (errcode={ec})"
                    )
                log.info("Authenticated with WeCom (bot=%s)", self.bot_id[:16])
                return
        # unreachable

    async def send(self, payload):
        async with self._lock:
            if self.ws:
                await self.ws.send(json.dumps(payload, ensure_ascii=False))

    async def recv(self):
        if self.ws:
            return await self.ws.recv()
        raise RuntimeError("Not connected")

    async def close(self):
        if self.ws:
            await self.ws.close()
            self.ws = None


# ---------------------------------------------------------------------------
# Gateway local WebSocket server
# ---------------------------------------------------------------------------


class GatewaySlot:
    """Represents one gateway (Hermes or OpenClaw) connected via local WS."""

    def __init__(self, tag, port, enabled):
        self.tag = tag
        self.port = port
        self.enabled = enabled
        self.ws = None          # current gateway websocket connection
        self._server = None
        self._inbound_queue = asyncio.Queue(maxsize=500)

    async def start(self, on_gateway_msg):
        """Start the local WebSocket server."""
        if not self.enabled:
            return

        async def handler(websocket):
            log.info("[%s] Gateway connected from %s", self.tag, websocket.remote_address)
            self.ws = websocket
            try:
                async for raw in websocket:
                    try:
                        payload = json.loads(raw)
                        await on_gateway_msg(self, payload)
                    except json.JSONDecodeError:
                        log.warning("[%s] Non-JSON from gateway", self.tag)
            except websockets.ConnectionClosed:
                pass
            finally:
                log.info("[%s] Gateway disconnected", self.tag)
                self.ws = None

        self._server = await ws_serve(handler, "127.0.0.1", self.port)
        log.info("[%s] Local WS server on :%d", self.tag, self.port)

    async def forward(self, payload):
        """Send a message to the connected gateway."""
        if self.ws:
            try:
                await self.ws.send(json.dumps(payload, ensure_ascii=False))
                return True
            except websockets.ConnectionClosed:
                log.warning("[%s] Gateway WS closed, dropping message", self.tag)
                self.ws = None
        return False

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()


# ---------------------------------------------------------------------------
# Main proxy logic
# ---------------------------------------------------------------------------


class WeComProxy:
    """Orchestrates the upstream connection and local gateway servers."""

    def __init__(self, *, ws_url, bot_id, secret, state, hermes, openclaw):
        self.upstream = Upstream(ws_url, bot_id, secret)
        self.state = state
        self.hermes = hermes    # GatewaySlot
        self.openclaw = openclaw  # GatewaySlot
        self._req_id_map = {}   # req_id -> GatewaySlot (track who owns a respond)
        self._req_chat_map = {} # req_id -> chat_id (for /both respond→send conversion)
        self._both_req_ids = set()  # req_ids that are part of a /both routing
        self._running = True

    async def start(self):
        """Connect upstream, start local servers, enter event loop."""
        # Start local servers first so gateways can connect
        await self.hermes.start(self._on_gateway_msg)
        await self.openclaw.start(self._on_gateway_msg)

        # Connect to real WeCom
        await self.upstream.connect()
        log.info("WeCom proxy fully started")

        # Run event loops
        tasks = [
            asyncio.create_task(self._upstream_loop()),
            asyncio.create_task(self._heartbeat_loop()),
        ]
        await asyncio.gather(*tasks)

    async def _upstream_loop(self):
        """Read messages from real WeCom and route them."""
        backoff_idx = 0
        while self._running:
            try:
                raw = await self.upstream.recv()
                payload = json.loads(raw)
                await self._handle_upstream(payload)
                backoff_idx = 0
            except (websockets.ConnectionClosed, RuntimeError) as e:
                if not self._running:
                    break
                delay = RECONNECT_BACKOFF[min(backoff_idx, len(RECONNECT_BACKOFF) - 1)]
                log.warning("Upstream disconnected (%s), reconnecting in %ds", e, delay)
                await asyncio.sleep(delay)
                backoff_idx += 1
                try:
                    await self.upstream.connect()
                    log.info("Upstream reconnected")
                except Exception as exc:
                    log.error("Reconnect failed: %s", exc)
            except json.JSONDecodeError:
                log.warning("Non-JSON from upstream")
            except Exception as e:
                log.error("Upstream error: %s", e, exc_info=True)
                await asyncio.sleep(2)

    async def _heartbeat_loop(self):
        """Send periodic pings to real WeCom."""
        while self._running:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            try:
                await self.upstream.send({
                    "cmd": APP_CMD_PING,
                    "headers": {"req_id": new_req_id("ping")},
                    "body": {},
                })
            except Exception as e:
                log.debug("Heartbeat failed: %s", e)

    async def _handle_upstream(self, payload):
        """Process a message from real WeCom."""
        cmd_type = payload.get("cmd", "")

        # Ping from server
        if cmd_type == APP_CMD_PING:
            return

        # Event callback (ignore)
        if cmd_type == APP_CMD_EVENT_CALLBACK:
            return

        # Message callback → route
        if cmd_type in CALLBACK_CMDS:
            await self._route_callback(payload)
            return

        # Response to our send/respond/upload → route back to originating gateway
        headers = payload.get("headers") or {}
        req_id = headers.get("req_id", "")
        if req_id in self._req_id_map:
            slot = self._req_id_map.pop(req_id)
            await slot.forward(payload)
            return

        # Unknown or untracked — log and forward to both (best effort)
        log.debug("Untracked upstream msg cmd=%s req_id=%s", cmd_type, req_id)

    async def _route_callback(self, payload):
        """Route an inbound message callback to the appropriate gateway(s)."""
        body = payload.get("body") or {}
        from_info = body.get("from") or {}
        uid = from_info.get("userid", "unknown")
        chat_id = body.get("chatid", "")
        chat_type = body.get("chattype", "single")
        headers = payload.get("headers") or {}
        req_id = headers.get("req_id", "")

        text = extract_text(body)
        # Strip @mention for command detection (group chats have "@botname /cmd")
        clean_text = strip_mention(text) if text else ""
        log.info("Msg from=%s chat=%s type=%s text=%s",
                 uid[:16], chat_type, body.get("msgtype", "?"), text[:30] if text else "")

        # First-contact welcome (DMs only, non-command messages)
        if chat_type == "single" and self.state.should_show_status(uid):
            if clean_text and not clean_text.startswith("/"):
                welcome = cmd(self.state, uid, "/whoami")
                if welcome:
                    await self.upstream.send(make_send_msg(chat_id, welcome))
                self.state.mark_status_shown(uid)

        # Check for slash commands (both DMs and group @mentions)
        if clean_text:
            reply = cmd(self.state, uid, clean_text)
            if reply is not None:
                await self.upstream.send(make_send_msg(chat_id, reply))
                return

        route = self.state.get(uid)

        if route == Route.HERMES:
            self._req_id_map[req_id] = self.hermes
            await self.hermes.forward(payload)

        elif route == Route.OPENCLAW:
            self._req_id_map[req_id] = self.openclaw
            await self.openclaw.forward(payload)

        elif route == Route.BOTH:
            # Primary gateway gets original req_id
            self._req_id_map[req_id] = self.hermes
            self._both_req_ids.add(req_id)
            self._req_chat_map[req_id] = chat_id
            await self.hermes.forward(payload)

            # Secondary gateway gets a new req_id
            alt_payload = json.loads(json.dumps(payload))
            alt_req_id = new_req_id("both")
            alt_payload["headers"]["req_id"] = alt_req_id
            self._req_id_map[alt_req_id] = self.openclaw
            self._both_req_ids.add(alt_req_id)
            self._req_chat_map[alt_req_id] = chat_id
            await self.openclaw.forward(alt_payload)

    async def _on_gateway_msg(self, slot, payload):
        """Handle a message from a gateway (Hermes or OpenClaw)."""
        cmd_type = payload.get("cmd", "")
        headers = payload.get("headers") or {}
        req_id = headers.get("req_id", "")

        # Subscribe request → fake success
        if cmd_type == APP_CMD_SUBSCRIBE:
            await slot.forward(make_subscribe_ack(req_id))
            log.info("[%s] Faked subscribe ack", slot.tag)
            return

        # Ping from gateway → ack locally
        if cmd_type == APP_CMD_PING:
            await slot.forward(make_ping_ack(req_id))
            return

        # Respond commands
        if cmd_type in RESPOND_CMDS:
            if req_id in self._both_req_ids:
                # /both mode: convert respond to proactive send with tag
                body = payload.get("body") or {}
                chat_id = self._req_chat_map.get(req_id, body.get("chatid", ""))
                text = self._extract_response_text(body)
                if text and chat_id:
                    tagged = make_send_msg(chat_id, text, tag=f"[{slot.tag}]")
                    self._req_id_map[tagged["headers"]["req_id"]] = slot
                    await self.upstream.send(tagged)
                self._both_req_ids.discard(req_id)
                self._req_id_map.pop(req_id, None)
                self._req_chat_map.pop(req_id, None)
                return

            # Single route: forward respond directly to real WeCom
            self._req_id_map[req_id] = slot
            await self.upstream.send(payload)
            return

        # Send / Upload commands → passthrough to upstream
        if cmd_type in PASSTHROUGH_CMDS:
            self._req_id_map[req_id] = slot
            await self.upstream.send(payload)
            return

        # Unknown command
        log.debug("[%s] Unknown gateway cmd: %s", slot.tag, cmd_type)

    def _extract_response_text(self, body):
        """Extract text from a respond_msg body."""
        msgtype = body.get("msgtype", "")
        if msgtype == "markdown":
            return (body.get("markdown") or {}).get("content", "")
        if msgtype == "text":
            return (body.get("text") or {}).get("content", "")
        if msgtype == "stream":
            return (body.get("stream") or {}).get("content", "")
        return ""

    async def stop(self):
        self._running = False
        await self.hermes.stop()
        await self.openclaw.stop()
        await self.upstream.close()
        log.info("WeCom proxy stopped")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main():
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).parent / ".env")

    ws_url = os.getenv("WECOM_WS_URL", "wss://openws.work.weixin.qq.com")
    bot_id = os.getenv("WECOM_BOT_ID", "")
    secret = os.getenv("WECOM_SECRET", "")
    hermes_port = int(os.getenv("WECOM_HERMES_PORT", "29998"))
    oc_port = int(os.getenv("WECOM_OPENCLAW_PORT", "29999"))
    state_file = os.getenv("WECOM_STATE_FILE",
                           str(Path(__file__).parent / "wecom_state.json"))
    log_file = os.getenv("WECOM_LOG_FILE",
                         str(Path(__file__).parent / "wecom_proxy.log"))
    hermes_on = os.getenv("WECOM_HERMES_ENABLED", "true").lower() in ("true", "1")
    oc_on = os.getenv("WECOM_OPENCLAW_ENABLED", "true").lower() in ("true", "1")

    handlers = [logging.FileHandler(log_file, encoding="utf-8")]
    if sys.stdout.isatty():
        handlers.append(logging.StreamHandler(sys.stdout))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=handlers,
    )

    if not bot_id or not secret:
        log.error("WECOM_BOT_ID and WECOM_SECRET are required!")
        sys.exit(1)

    state = State(state_file)

    hermes = GatewaySlot("Hermes Agent", hermes_port, hermes_on)
    openclaw = GatewaySlot("OpenClaw", oc_port, oc_on)

    proxy = WeComProxy(
        ws_url=ws_url,
        bot_id=bot_id,
        secret=secret,
        state=state,
        hermes=hermes,
        openclaw=openclaw,
    )

    log.info("=" * 60)
    log.info("WeCom WebSocket Proxy")
    log.info("Upstream: %s", ws_url)
    log.info("Bot: %s", bot_id[:16] + "...")
    log.info("Hermes WS: :%d (enabled=%s)", hermes_port, hermes_on)
    log.info("OpenClaw WS: :%d (enabled=%s)", oc_port, oc_on)
    log.info("=" * 60)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def shutdown(sig, frame):
        log.info("Shutting down...")
        loop.call_soon_threadsafe(loop.stop)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    try:
        loop.run_until_complete(proxy.start())
    except KeyboardInterrupt:
        pass
    finally:
        loop.run_until_complete(proxy.stop())
        loop.close()
        log.info("Stopped")


if __name__ == "__main__":
    main()
