> 本插件源码维护在 [VoidInTheShell/solwind](https://github.com/VoidInTheShell/solwind) 的 `adapters/astrbot/astrbot_plugin_wechat_onebot/` 目录。
> 独立仓库 [solwind-adapter-astrbot](https://github.com/VoidInTheShell/solwind-adapter-astrbot) 仅在每次正式版发布时自动镜像同步，问题反馈与修改请提交到主仓库。

# AstrBot 微信插件

从 [SolWind Releases](https://github.com/VoidInTheShell/solwind/releases) 下载 `solwind-adapter-astrbot-<ver>.zip`，在 AstrBot 插件页通过 URL 或上传安装。也可将此目录复制到部署的 `data/plugins/astrbot_plugin_wechat_onebot/`，在框架环境中执行 `python -m pip install -r data/plugins/astrbot_plugin_wechat_onebot/requirements.txt`。

安装或升级后重启 AstrBot，按 [ENABLE.md](ENABLE.md) 添加独立的 `wechat_onebot` 平台与端点。会话和权限用原生 wxid / room ID。能力发现不拦截普通调用，网关的 `1404` 使当前调用失败，后续调用可继续。

测试位于 `tests/`，固定依赖、上游版本和 CI 复现命令见 [适配器说明](../../README.md)。

客户端已内置于 `_vendor/`，无需单独安装；requirements 仅包含带上界的普通索引依赖 `websockets` 和 `httpx`。安装或复制时保留整个 `_vendor/` 目录。
