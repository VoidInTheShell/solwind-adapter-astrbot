"""Exercise the plugin against in-process gateways, never a real account."""

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
from plugins.astrbot_plugin_wechat_onebot._vendor.wechat_onebot_client import Capabilities, UnsupportedActionError
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from astrbot.api.event import MessageChain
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
from astrbot.core.platform.message_session import MessageSession
from astrbot.core.platform.message_type import MessageType
from astrbot.core.platform.register import platform_cls_map
from astrbot.core.star.filter.platform_adapter_type import (
    PlatformAdapterType,
    PlatformAdapterTypeFilter,
)
from astrbot.core.star.star_manager import PluginManager
from plugins.astrbot_plugin_wechat_onebot import main as plugin_module
from plugins.astrbot_plugin_wechat_onebot.main import (
    UncertainSendError,
    WechatMessageEvent,
    WechatOneBotAdapter,
)


def wire_message(group=True, offset=0):
    """Return a synthetic event whose numeric IDs may change after a rebuild."""
    return {
        "time": 123,
        "self_id": 1 + offset,
        "post_type": "message",
        "message_type": "group" if group else "private",
        "sub_type": "normal" if group else "friend",
        "message_id": 20 + offset,
        "user_id": 2 + offset,
        "group_id": 3 + offset,
        "sender": {
            "user_id": 2 + offset,
            "nickname": "Alice",
            "wechat": {"user": "wxid_alice"},
        },
        "wechat": {
            "platform": "wechat",
            "user": "wxid_alice",
            "group": "room@chatroom",
            "message_id": "native-message",
        },
        "message": [{"type": "text", "data": {"text": "hello"}}],
        "raw_message": "hello",
        "font": 0,
    }


class Gateway:
    def __init__(self):
        self.calls = []
        self.offset = 0
        self.pending = None
        self.reject_action = None
        self.platform = "wechat"
        self.ws = None
        self.segments = ["text", "at", "reply", "image", "record", "video", "file"]

    async def handle(self, ws):
        self.ws = ws
        async for frame in ws:
            request = json.loads(frame)
            self.calls.append(request)
            action, params = request["action"], request.get("params", {})
            data, code = {}, 0
            if action == self.reject_action:
                code = 1404
            elif action == "get_version_info":
                data = {
                    "platform": self.platform,
                    "app_name": "AnyCompatibilityName",
                    "app_version": "1",
                    "protocol_version": "v11",
                }
            elif action == "wechat_get_capabilities":
                data = {
                    "platform": "wechat",
                    "actions": [
                        "wechat_resolve_id",
                        "send_group_msg",
                        "send_private_msg",
                        "get_msg",
                        "get_stranger_info",
                        "get_group_member_info",
                        "get_group_file_url",
                        "get_private_file_url",
                        "get_image",
                        "get_record",
                        "get_file",
                    ],
                    "segments": self.segments,
                    "media": {
                        "image": True,
                        "record": True,
                        "video": True,
                        "file": True,
                    },
                }
            elif action == "wechat_resolve_id":
                native = params.get("wechat_id") or (
                    "wxid_bot" if params.get("id") == 1 + self.offset else "wxid_alice"
                )
                data = {
                    "kind": params["kind"],
                    "wechat_id": native,
                    "id": params.get("id", 3 + self.offset),
                }
            elif action in {"get_group_member_info", "get_stranger_info"}:
                data = {
                    "nickname": "Alice",
                    "card": "Room Alice",
                    "wechat": {"user": "wxid_alice"},
                }
            elif action == "get_msg":
                data = wire_message(offset=self.offset)
                data["wechat"]["message_id"] = "native-quote"
            elif action.startswith("get_"):
                data = {"url": "https://fake.invalid/media", "file": "media"}
            elif action.startswith("send_"):
                if self.pending:
                    code = 1504
                    data = {
                        "state": self.pending,
                        "needs_review": self.pending == "needs_review",
                        "idempotency_key": params["idempotency_key"],
                    }
                else:
                    data = {"message_id": 42, "wechat_message_ids": [42]}
            elif action == "wechat_get_send_status":
                data = {
                    "state": "accepted",
                    "needs_review": False,
                    "parts": [{"message_id": 42, "state": "accepted", "key": "part"}],
                }
            else:
                code = 1404
            await ws.send(
                json.dumps(
                    {
                        "status": "ok" if not code else "failed",
                        "retcode": code,
                        "data": data,
                        "echo": request["echo"],
                    }
                )
            )


@asynccontextmanager
async def connected(mode="forward", gateway=None):
    gateway = gateway or Gateway()
    queue = asyncio.Queue()
    server = peer = pump = None
    config = {
        "id": "wechat-test",
        "mode": mode,
        "host": "127.0.0.1",
        "port": 0,
        "path": "/wechat/ws",
        "token": "fake-token",
    }
    if mode == "forward":
        server = await serve(gateway.handle, "127.0.0.1", 0)
        config["url"] = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/wechat/ws"
    adapter = WechatOneBotAdapter(config, {}, queue)
    await adapter.client.start()
    try:
        if mode == "reverse":
            peer = await connect(
                adapter.client.bound_url,
                additional_headers={
                    "Authorization": "Bearer fake-token",
                    "X-Self-ID": "1",
                    "X-Client-Role": "Universal",
                },
                proxy=None,
            )
            pump = asyncio.create_task(gateway.handle(peer))
        await asyncio.wait_for(adapter.client.wait_until_ready(), 3)
        yield adapter, gateway
    finally:
        await adapter.terminate()
        if peer:
            await peer.close()
        if pump:
            await pump
        if server:
            server.close()
            await server.wait_closed()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["forward", "reverse"])
async def test_transport_native_sessions_and_reply(mode):
    async with connected(mode) as (adapter, gateway):
        raw = wire_message()
        raw["message"] += [
            {"type": "at", "data": {"qq": "2"}},
            {"type": "reply", "data": {"id": "19"}},
        ]
        message = await adapter.convert_message(raw)
        event = WechatMessageEvent(message, adapter)
        assert event.get_platform_name() == "wechat_onebot"
        assert not PlatformAdapterTypeFilter(PlatformAdapterType.AIOCQHTTP).filter(
            event, {}
        )
        assert PlatformAdapterTypeFilter(PlatformAdapterType.ALL).filter(event, {})
        assert event.unified_msg_origin == "wechat-test:GroupMessage:room@chatroom"
        assert message.sender.user_id == "wxid_alice"
        assert message.self_id == "wxid_bot"
        assert message.message[1].qq == "wxid_alice"
        assert message.message[1].name == "Room Alice"
        assert message.message[2].id == "native-quote"
        assert message.message[2].sender_id == "wxid_alice"
        await event.send(MessageChain([Plain("reply")]))
        assert gateway.calls[-1]["action"] == "send_group_msg"
        assert "idempotency_key" in gateway.calls[-1]["params"]
        assert platform_cls_map["wechat_onebot"] is WechatOneBotAdapter
        await gateway.ws.send(json.dumps(raw))
        queued = await asyncio.wait_for(adapter._event_queue.get(), 2)
        assert queued.unified_msg_origin == event.unified_msg_origin
        await gateway.ws.send(json.dumps({**raw, "post_type": "message_sent"}))
        await gateway.ws.send(json.dumps(raw))
        queued = await asyncio.wait_for(adapter._event_queue.get(), 2)
        assert queued.get_sender_id() == "wxid_alice"
        assert adapter._event_queue.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("group", [True, False])
async def test_rebuild_and_files(group):
    async with connected() as (adapter, gateway):
        raw = wire_message(group)
        raw["message"] += [
            {"type": "file", "data": {"file_id": "f", "name": "document"}}
        ]
        raw["message"] += [
            {"type": k, "data": {"file": "f", "url": "https://fake.invalid/media"}}
            for k in ("image", "record", "video")
        ]
        first = await adapter.convert_message(raw)
        assert isinstance(first.message[1], File)
        assert first.message[1].url == "https://fake.invalid/media"
        assert [type(s) for s in first.message[2:]] == [Image, Record, Video]
        action = "get_group_file_url" if group else "get_private_file_url"
        assert any(c["action"] == action for c in gateway.calls)
    gateway = Gateway()
    gateway.offset = 100
    async with connected(gateway=gateway) as (adapter, _):
        second = await adapter.convert_message(wire_message(group, offset=100))
        assert second.session_id == first.session_id
        assert second.sender.user_id == first.sender.user_id
        assert second.message_id == first.message_id


@pytest.mark.asyncio
async def test_forward_flatten_split_and_idempotency():
    async with connected() as (adapter, gateway):
        chain = MessageChain(
            [
                Nodes(
                    [
                        Node(
                            [
                                Plain("long " * 3000),
                                Image.fromBase64("YQ=="),
                                Plain("tail"),
                            ]
                        )
                    ]
                )
            ]
        )
        await adapter.send_chain("room@chatroom", True, chain, "business-1")
        sends = [c for c in gateway.calls if c["action"].startswith("send_")]
        assert [[s["type"] for s in c["params"]["message"]] for c in sends] == [
            ["text"],
            ["image"],
            ["text"],
        ]
        keys = [c["params"]["idempotency_key"] for c in sends]
        assert len(set(keys)) == 3
        await adapter.send_chain("room@chatroom", True, chain, "business-1")
        assert [
            c["params"]["idempotency_key"]
            for c in gateway.calls
            if c["action"].startswith("send_")
        ][3:] == keys
        assert not any("forward" in c["action"] for c in gateway.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["inflight", "needs_review"])
async def test_1504_never_resends(state):
    gateway = Gateway()
    gateway.pending = state
    async with connected(gateway=gateway) as (adapter, gateway):
        chain = MessageChain([Plain("pending")])
        if state == "needs_review":
            with pytest.raises(UncertainSendError):
                await adapter.send_chain("wxid_alice", False, chain, "same-business")
        else:
            await adapter.send_chain("wxid_alice", False, chain, "same-business")
        sends = [c for c in gateway.calls if c["action"].startswith("send_")]
        assert len(sends) == 1
        polls = [c for c in gateway.calls if c["action"] == "wechat_get_send_status"]
        assert bool(polls) == (state == "inflight")
        if polls:
            assert (
                polls[0]["params"]["idempotency_key"]
                == sends[0]["params"]["idempotency_key"]
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("capabilities", [None, {}])
async def test_capabilities_and_proactive_sessions(capabilities):
    gateway = Gateway()
    gateway.segments = ["text"]
    async with connected(gateway=gateway) as (adapter, gateway):
        adapter.client._capabilities = None if capabilities is None else Capabilities.from_mapping(capabilities)
        gateway.reject_action = "send_private_msg"
        with pytest.raises(UnsupportedActionError):
            await adapter.send_chain("wxid_alice", False, MessageChain([Plain("rejected")]), "reject-once")
        assert gateway.calls[-1]["action"] == "send_private_msg"
        gateway.reject_action = None
        gateway.calls.clear()
        chain = MessageChain([Image.fromBase64("YQ=="), Plain("supported")])
        session = MessageSession(
            "wechat-test", MessageType.FRIEND_MESSAGE, "wxid_alice"
        )
        await adapter.send_by_session(session, chain)
        sends = [c for c in gateway.calls if c["action"].startswith("send_")]
        assert [[s["type"] for s in call["params"]["message"]] for call in sends] == [["image"], ["text"]]
        await adapter.send_by_session(session, chain)
        assert (
            gateway.calls[-1]["params"]["idempotency_key"]
            == sends[-1]["params"]["idempotency_key"]
        )
        with pytest.raises(ValueError, match="different"):
            await adapter.send_by_session(
                MessageSession("qq", MessageType.FRIEND_MESSAGE, "wxid_alice"), chain
            )


@pytest.mark.parametrize(
    "config",
    [
        {"id": ""},
        {"id": "wx", "mode": "http"},
        {"id": "wx", "port": -1},
        {"id": "wx", "path": "bad"},
        {"id": "wx", "mode": "forward", "url": "http://example.invalid"},
    ],
)
def test_invalid_config(config):
    with pytest.raises(ValueError):
        WechatOneBotAdapter(config, {}, asyncio.Queue())


@pytest.mark.asyncio
async def test_wrong_platform_is_rejected():
    gateway = Gateway()
    gateway.platform = "qq"
    async with serve(gateway.handle, "127.0.0.1", 0) as server:
        adapter = WechatOneBotAdapter(
            {
                "id": "wx",
                "mode": "forward",
                "url": f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}",
            },
            {},
            asyncio.Queue(),
        )
        try:
            with pytest.raises(Exception, match="wechat|platform"):
                await adapter.client.start()
        finally:
            await adapter.terminate()


@pytest.mark.asyncio
async def test_bad_segments_and_private_mentions():
    async with connected() as (adapter, gateway):
        raw = wire_message(False)
        raw["message"] += [
            None,
            {"type": "at", "data": {"qq": 2}},
            {"type": "wechat_unsupported", "data": {}},
            {"type": "record", "data": {"file": "voice"}},
        ]
        message = await adapter.convert_message(raw)
        assert [type(s) for s in message.message] == [Plain, At, Record]
        assert message.message[1].qq == "wxid_alice"
        assert any(c["action"] == "get_stranger_info" for c in gateway.calls)
        assert any(c["action"] == "get_record" for c in gateway.calls)
        with pytest.raises(ValueError, match="native"):
            await adapter.convert_message({**raw, "wechat": {}})


def test_plugin_entrypoint_discovery():
    assert PluginManager._get_classes(plugin_module) == ["WechatOneBotPlugin"]


@pytest.mark.asyncio
async def test_outgoing_native_mentions_quote_and_media():
    async with connected() as (adapter, gateway):
        adapter.client._capabilities = None
        chain = MessageChain(
            [
                At(qq="wxid_alice"),
                Reply(id="native-quote"),
                Plain("hello"),
                Record(file="base64://YQ=="),
                Video(file="https://fake.invalid/video"),
                File(name="doc", url="https://fake.invalid/doc"),
            ]
        )
        await adapter.send_chain("room@chatroom", True, chain, "media-business")
        sends = [c for c in gateway.calls if c["action"].startswith("send_")]
        assert [[s["type"] for s in c["params"]["message"]] for c in sends] == [
            ["at", "reply", "text"],
            ["record"],
            ["video"],
            ["file"],
        ]
        assert isinstance(sends[0]["params"]["message"][0]["data"]["qq"], int)
        assert isinstance(sends[0]["params"]["message"][1]["data"]["id"], int)


@pytest.mark.asyncio
async def test_platform_run_and_terminate():
    adapter = WechatOneBotAdapter(
        {"id": "lifecycle", "host": "127.0.0.1", "port": 0}, {}, asyncio.Queue()
    )
    running = asyncio.create_task(adapter.run())
    try:
        for _ in range(100):
            if adapter.client.bound_port:
                break
            await asyncio.sleep(0.01)
        assert adapter.client.bound_port
        assert not running.done()
    finally:
        await adapter.terminate()
        await asyncio.wait_for(running, 2)


@pytest.mark.asyncio
async def test_local_voice_and_event_retry_key(tmp_path):
    voice = tmp_path / "voice.wav"
    voice.write_bytes(b"synthetic-audio")
    async with connected() as (adapter, gateway):
        event = WechatMessageEvent(
            await adapter.convert_message(wire_message()), adapter
        )
        gateway.pending = "needs_review"
        with pytest.raises(UncertainSendError):
            await event.send(MessageChain([Record(file=str(voice))]))
        first = [c for c in gateway.calls if c["action"] == "send_group_msg"][-1]
        gateway.pending = None
        await event.send(MessageChain([Record(file=str(voice))]))
        second = [c for c in gateway.calls if c["action"] == "send_group_msg"][-1]
        assert second["params"]["idempotency_key"] == first["params"]["idempotency_key"]
        assert (
            second["params"]["message"][0]["data"]["file"]
            == "base64://c3ludGhldGljLWF1ZGlv"
        )


def test_plugin_import_without_external_client():
    """Load a fresh plugin with the public client import explicitly blocked."""
    import subprocess
    import sys

    subprocess.run([sys.executable, "-c", 'import importlib\nimport importlib.abc\nimport sys\nclass BlockExternalClient(importlib.abc.MetaPathFinder):\n    def find_spec(self, fullname, path=None, target=None):\n        if fullname == "wechat_onebot_client" or fullname.startswith("wechat_onebot_client."):\n            raise ModuleNotFoundError("External client forbidden in standalone plugin test")\nsys.meta_path.insert(0, BlockExternalClient())\nplugin = importlib.import_module("plugins.astrbot_plugin_wechat_onebot.main")\nclient = importlib.import_module("plugins.astrbot_plugin_wechat_onebot._vendor.wechat_onebot_client")\nassert client.WechatOneBotClient.__module__.startswith("plugins.astrbot_plugin_wechat_onebot._vendor.")\nassert "wechat_onebot_client" not in sys.modules\n'], check=True)
