# Enable WeChat (OneBot)

This is a standalone AstrBot plugin. The source is managed in SolWind and distributed independently; AstrBot loads installed plugins from
`<ASTRBOT_ROOT>/data/plugins/`. QQ adapters and their configuration stay as-is.

1. Use Python **3.12 or newer** for the pinned AstrBot version. Copy this directory, including `main.py`,
   `metadata.yaml`, `requirements.txt` and the entire `_vendor/` directory, to
   `<ASTRBOT_ROOT>/data/plugins/astrbot_plugin_wechat_onebot/`.
2. Install its dependency in AstrBot's Python environment:
   `python -m pip install -r data/plugins/astrbot_plugin_wechat_onebot/requirements.txt`.
   Only bounded index packages (`websockets`, `httpx`) are installed. The client
   code is bundled in `_vendor/`; no separate client install is needed.
3. Restart AstrBot to load the plugin, then create a messaging platform of type
   **WeChat (OneBot)** (`wechat_onebot`). Give it a unique, permanent instance
   `id`, such as `wechat-main`, and set `enable` to `true`.
4. For reverse WS (recommended), set these platform fields:

   ```json
   {
     "id": "wechat-main",
     "type": "wechat_onebot",
     "enable": true,
     "mode": "reverse",
     "host": "0.0.0.0",
     "port": 6200,
     "path": "/wechat/ws",
     "token": "REPLACE_WITH_ENDPOINT_TOKEN",
     "url": ""
   }
   ```

   In SolWind, create/enable a **wsClient** endpoint. Its URL is
   `ws://ASTRBOT_REACHABLE_HOST:6200/wechat/ws`, with the same token. AstrBot
   listens; SolWind connects. Non-loopback targets require `wss://` with a TLS
   listener/proxy; the `ws://` example is for loopback. Prefer forward mode on
   a shared Docker network without TLS. Publish port 6200 when AstrBot runs in Docker.
   Use a separate endpoint and token for each backend/instance.
5. Alternatively, enable a SolWind **wsServer** endpoint, and set AstrBot's
   `mode` to `forward`, `url` to that endpoint's full `ws://` or `wss://` URL,
   and `token` to its token. `host`, `port`, and `path` apply only to reverse
   mode. AstrBot connects; SolWind listens.
6. Keep SolWind's reported `platform` equal to `wechat`. The client validates
   `get_version_info.platform`; its compatibility `app_name` does not matter.
   Startup discovers `wechat_get_capabilities`. Capabilities only control agent feature exposure; sends and lookups call the gateway directly. A 1404 fails that call only; unsupported inbound segments are skipped independently.
7. Configure AstrBot's administrator/permission lists with native `wxid` values,
   and group lists with native `...@chatroom` values. Sessions have the shape
   `wechat-main:GroupMessage:room@chatroom` or
   `wechat-main:FriendMessage:wxid_user`. Preserve the instance ID to preserve
   sessions across restarts and gateway database rebuilds. This plugin does not
   migrate histories created under aiocqhttp's numeric sessions.
8. QQ plugins filtering for `aiocqhttp` do not match `wechat_onebot`. Review
   plugins that call raw QQ actions before enabling them for WeChat. Long text
   remains text; explicit Node/Nodes content is flattened and split into text
   and individual media sends, never OneBot forward actions (WeChat returns
   1404 for those).

Inbound quotes use `get_msg`; names use `get_group_member_info` or
`get_stranger_info`; file references use `get_group_file_url` or
`get_private_file_url`. Ensure the advertised SolWind media URLs are reachable
from AstrBot. Outgoing images reuse AstrBot's aiocqhttp serializer; voice uses
HTTP/base64 or reads local bytes directly, avoiding QQ-specific transcoding.
Outgoing local files/video use the existing file URI/callback URL
behavior, so a file URI requires a shared gateway-visible allowed directory;
otherwise supply an HTTP URL or configure AstrBot's file callback URL.

Replies derive idempotency keys from the instance, native inbound message,
reply ordinal, split ordinal and payload. Retrying a failed send on the same
event retains its ordinal. Proactive callers should set and persist
`message_chain.wechat_request_id` to a business request ID before the first
send, and reuse it with the same payload on retries; otherwise the adapter
generates one and retains it on that chain object. Distinct intentional sends
need distinct business IDs. On 1504 the shared client polls `inflight` using
the same key; `needs_review` or exhausted polling raises `UncertainSendError`
containing the key, halting remaining split parts. Review that key read-only;
never retry an uncertain send with a fresh business ID.

Validation (in-process synthetic gateways only):

```sh
python -m pytest tests/test_wechat_onebot.py -q
ruff format .
ruff check .
```

Real gateway/account acceptance, actual recipient delivery, and Windows/macOS
execution are outside the fake-gateway checks.
