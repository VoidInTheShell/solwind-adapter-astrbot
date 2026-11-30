"""SolWind platform plugin; gateway integers are used only at the wire boundary."""

import asyncio
import base64
import hashlib
import json
import uuid
from pathlib import Path
from urllib.parse import urlparse

from ._vendor.wechat_onebot_client import WechatOneBotClient

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent
from astrbot.api.message_components import (
    At,
    File,
    Image,
    Node,
    Nodes,
    Plain,
    Record,
    Reply,
    Video,
)
from astrbot.api.platform import (
    AstrBotMessage,
    Group,
    MessageMember,
    MessageType,
    Platform,
    PlatformMetadata,
)
from astrbot.api.star import Star
from astrbot.core.platform.register import register_platform_adapter
from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
    AiocqhttpMessageEvent,
)
from astrbot.core.utils.media_utils import file_uri_to_path


class UncertainSendError(RuntimeError):
    """A send needs read-only review; callers must retain the original key."""


class WechatMessageEvent(AstrMessageEvent):
    def __init__(self, message, adapter):
        super().__init__(
            message.message_str, message, adapter.meta(), message.session_id
        )
        self.adapter = adapter
        self.bot = adapter.client
        self._send_step = 0

    async def send(self, message):
        """Send one reply using the native inbound message as its business identity.

        Args:
            message: AstrBot message chain.
        """
        await self.adapter.send_chain(
            self.message_obj.group_id or self.get_sender_id(),
            self.message_obj.type == MessageType.GROUP_MESSAGE,
            message,
            f"{self.message_obj.message_id}:{self._send_step}",
        )
        self._send_step += 1
        await super().send(message)


@register_platform_adapter(
    "wechat_onebot",
    "SolWind WeChat via OneBot v11",
    adapter_display_name="WeChat (OneBot)",
    support_streaming_message=False,
    default_config_tmpl={
        "id": "wechat",
        "type": "wechat_onebot",
        "enable": False,
        "mode": "reverse",
        "host": "0.0.0.0",
        "port": 6200,
        "path": "/wechat/ws",
        "url": "",
        "token": "",
    },
)
class WechatOneBotAdapter(Platform):
    def __init__(self, platform_config, platform_settings, event_queue):
        super().__init__(platform_config, event_queue)
        mode = platform_config.get("mode", "reverse")
        host = platform_config.get("host", "0.0.0.0")
        port = platform_config.get("port", 6200)
        path = platform_config.get("path", "/wechat/ws")
        url = platform_config.get("url", "")
        token = platform_config.get("token", "")
        if not isinstance(platform_config.get("id"), str) or not platform_config["id"]:
            raise ValueError("A unique platform instance id is required")
        if mode not in {"reverse", "forward"} or not isinstance(token, str):
            raise ValueError("mode must be reverse or forward; token must be a string")
        if mode == "reverse" and (
            not isinstance(host, str)
            or not host
            or not isinstance(port, int)
            or not 0 <= port <= 65535
            or not isinstance(path, str)
            or not path.startswith("/")
            or "?" in path
            or "#" in path
        ):
            raise ValueError("Invalid reverse WebSocket host, port or path")
        if mode == "forward" and (
            urlparse(url).scheme not in {"ws", "wss"} or not urlparse(url).hostname
        ):
            raise ValueError("url must be an absolute ws:// or wss:// URL")
        self.metadata = PlatformMetadata(
            name="wechat_onebot",
            id=platform_config["id"],
            description="SolWind WeChat via OneBot v11",
            adapter_display_name="WeChat (OneBot)",
            support_streaming_message=False,
        )
        options = {"access_token": token, "namespace": platform_config["id"]}
        self.client = (
            WechatOneBotClient.reverse(host=host, port=port, path=path, **options)
            if mode == "reverse"
            else WechatOneBotClient.forward(url, **options)
        )
        self._stop = asyncio.Event()
        self.client.on_message(self.receive)

    def meta(self):
        """Return this instance's platform metadata."""
        return self.metadata

    def get_client(self):
        """Return the shared WeChat client."""
        return self.client

    async def run(self):
        """Listen/connect until platform termination, with library identity checks."""
        try:
            await self.client.start()
            await self._stop.wait()
        finally:
            await self.client.close()

    async def terminate(self):
        """Close sockets and unblock the platform runner."""
        self._stop.set()
        await self.client.close()

    async def action(self, name, **params):
        """Call the gateway directly; capabilities describe feature exposure only.

        Args:
            name: OneBot action name.
            **params: Wire parameters using mapped integer IDs.

        Returns:
            The action's data object.

        """
        return await self.client.call_action(name, params)

    async def convert_message(self, raw, get_reply=True):
        """Convert a wire message while keeping persistent identities native.

        Args:
            raw: OneBot message mapping, including its wechat extension.
            get_reply: Resolve one level of quoted messages.

        Returns:
            An AstrBot message containing supported segments.

        Raises:
            ValueError: Native sender, target or message identity is missing.
        """
        ext = raw.get("wechat", {})
        sender = raw.get("sender", {})
        native_user = ext.get("user") or sender.get("wechat", {}).get("user")
        group = raw.get("message_type") == "group"
        native_group = ext.get("group")
        if not native_user or not ext.get("message_id") or (group and not native_group):
            raise ValueError("Missing native WeChat message identity")
        abm = AstrBotMessage()
        abm.type = MessageType.GROUP_MESSAGE if group else MessageType.FRIEND_MESSAGE
        abm.group = Group(native_group) if group else None
        abm.self_id = await self.client.resolve_to_native_id("user", raw["self_id"])
        abm.sender = MessageMember(
            native_user, sender.get("card") or sender.get("nickname") or native_user
        )
        abm.session_id = native_group if group else native_user
        abm.message_id = ext["message_id"]
        abm.timestamp = raw.get("time", 0)
        abm.raw_message = raw
        abm.message = []
        segments = raw.get("message", [])
        if isinstance(segments, str):
            segments = [{"type": "text", "data": {"text": segments}}]
        for segment in segments:
            kind = (
                segment.get("type", "unknown")
                if isinstance(segment, dict)
                else "unknown"
            )
            try:
                data = segment["data"]
                if kind == "text":
                    abm.message.append(Plain(data["text"]))
                elif kind == "at":
                    if str(data["qq"]) == "all":
                        abm.message.append(At(qq="all", name="Everyone"))
                        continue
                    params = {"user_id": int(data["qq"])}
                    action = "get_stranger_info"
                    if group:
                        params["group_id"] = raw["group_id"]
                        action = "get_group_member_info"
                    info = await self.action(action, **params)
                    native = info.get("wechat", {}).get(
                        "user"
                    ) or await self.client.resolve_to_native_id("user", int(data["qq"]))
                    name = info.get("card") or info.get("nickname")
                    if not name and group:
                        info = await self.action(
                            "get_stranger_info", user_id=int(data["qq"])
                        )
                        name = info.get("nickname")
                    abm.message.append(At(qq=native, name=name or native))
                elif kind == "reply" and get_reply:
                    quoted = await self.action("get_msg", message_id=int(data["id"]))
                    quoted.setdefault("self_id", raw["self_id"])
                    reply = await self.convert_message(quoted, get_reply=False)
                    abm.message.append(
                        Reply(
                            id=reply.message_id,
                            chain=reply.message,
                            sender_id=reply.sender.user_id,
                            sender_nickname=reply.sender.nickname,
                            message_str=reply.message_str,
                        )
                    )
                elif kind in {"image", "record", "video", "file"}:
                    url = data.get("url")
                    if not url:
                        file_id = data.get("file_id") or data.get("file")
                        if kind == "file":
                            action = (
                                "get_group_file_url"
                                if group
                                else "get_private_file_url"
                            )
                            params = {
                                "file_id": file_id,
                                "group_id" if group else "user_id": raw["group_id"]
                                if group
                                else raw["user_id"],
                            }
                        else:
                            action = {
                                "image": "get_image",
                                "record": "get_record",
                                "video": "get_file",
                            }[kind]
                            params = {"file_id" if kind == "video" else "file": file_id}
                        url = (await self.action(action, **params))["url"]
                    if kind == "file":
                        component = File(name=data.get("name") or "file", url=url)
                    else:
                        component = {"image": Image, "record": Record, "video": Video}[
                            kind
                        ](file=url, url=url)
                    abm.message.append(component)
                else:
                    logger.debug("Skipping unsupported WeChat segment: %s", kind)
            except Exception as exc:
                logger.warning("Skipping WeChat segment %s: %s", kind, exc)
        abm.message_str = "".join(s.text for s in abm.message if isinstance(s, Plain))
        return abm

    async def receive(self, event):
        """Queue an inbound message, degrading failures per message.

        Args:
            event: Shared client's typed message event.
        """
        if event.is_self_sent:
            return
        try:
            message = await self.convert_message(event.raw)
            self.commit_event(WechatMessageEvent(message, self))
        except Exception as exc:
            logger.warning("Skipping invalid WeChat message: %s", exc)

    async def send_chain(self, target, is_group, chain, request_id):
        """Split text and media without invoking QQ forwarding actions.

        Args:
            target: Native user or room ID.
            is_group: Whether the target is a room.
            chain: AstrBot message chain.
            request_id: Stable business identifier, retained across retries.

        Raises:
            UncertainSendError: Acceptance is uncertain; do not resend a new key.
        """
        components = list(chain.chain)
        messages, pending = [], []
        while components:
            component = components.pop(0)
            if isinstance(component, Nodes):
                components[0:0] = component.nodes
                continue
            if isinstance(component, Node):
                components[0:0] = component.content
                continue
            kind = "text" if isinstance(component, Plain) else component.type.lower()
            try:
                if isinstance(component, Record):
                    # WeChat accepts audio directly; QQ's WAV conversion needs ffmpeg.
                    source = component.url or component.file or component.path
                    if not source.startswith(("https://", "http://", "base64://")):
                        path = Path(
                            file_uri_to_path(source)
                            if source.startswith("file://")
                            else source
                        )
                        content = await asyncio.to_thread(path.read_bytes)
                        source = "base64://" + base64.b64encode(content).decode("ascii")
                    segment = {"type": "record", "data": {"file": source}}
                else:
                    segment = await AiocqhttpMessageEvent._from_segment_to_dict(
                        component
                    )
                if kind == "at" and str(segment["data"]["qq"]) != "all":
                    segment["data"]["qq"] = await self.client.resolve_to_numeric_id(
                        "user", str(segment["data"]["qq"])
                    )
                elif kind == "reply":
                    segment["data"]["id"] = await self.client.resolve_to_numeric_id(
                        "message", str(segment["data"]["id"])
                    )
            except Exception as exc:
                logger.warning("Skipping outgoing WeChat segment %s: %s", kind, exc)
                continue
            if kind in {"text", "at", "reply"}:
                pending.append(segment)
            else:
                if pending:
                    messages.append(pending)
                    pending = []
                messages.append([segment])
        if pending:
            messages.append(pending)
        send = (
            self.client.send_to_native_group
            if is_group
            else self.client.send_to_native_user
        )
        for index, message in enumerate(messages):
            # Include content so distinct sends under a business request cannot alias.
            digest = hashlib.sha256(
                json.dumps(message, sort_keys=True).encode()
            ).hexdigest()
            outcome = await send(
                target, message, request_id=request_id, step=f"{index}:{digest}"
            )
            if outcome.is_uncertain:
                logger.error(
                    "WeChat send uncertain; retain key %s for review",
                    outcome.idempotency_key,
                )
                raise UncertainSendError(outcome.idempotency_key)

    async def send_by_session(self, session, message_chain):
        """Send proactively to a persisted native session.

        Args:
            session: AstrBot session with this instance ID and native target.
            message_chain: Chain; retain wechat_request_id across caller retries.
        """
        if session.platform_id != self.meta().id:
            raise ValueError("Session belongs to a different platform instance")
        if not getattr(message_chain, "wechat_request_id", None):
            message_chain.wechat_request_id = uuid.uuid4().hex
        await self.send_chain(
            session.session_id,
            session.message_type == MessageType.GROUP_MESSAGE,
            message_chain,
            message_chain.wechat_request_id,
        )


class WechatOneBotPlugin(Star):
    """Loading this plugin registers the independent platform adapter."""
