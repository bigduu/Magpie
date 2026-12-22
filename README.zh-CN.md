# 鹊 Magpie

[安装](#安装) · [配置](#配置) · [发送第一条消息](#发送第一条消息) · [发布记录](https://github.com/bigduu/Magpie/releases) · [English](README.md)

**在飞书、Lark 或 Telegram 里给 Bamboo 派任务。** 用手机发消息，回答助手的追问，在原对话里收结果。[Bamboo](https://github.com/bigduu/Bamboo-agent/blob/dev/README.zh-CN.md) 在你的电脑或服务器上执行任务，鹊负责传递消息。

![用户询问测试命令，收到回答后在同一对话中追问 --locked 参数的含义。](docs/demos/chat-zh.svg)

*对话示意。鹊根据平台、聊天和发送者找到对应的 Bamboo 会话，让你能接着上次的话题聊。*

## 安装

先启动 Bamboo 并配置好可用的模型。[鹊 v0.2.0](https://github.com/bigduu/Magpie/releases/tag/v0.2.0) 通过 Chat API 发送消息，需要 [Bamboo v2026.12.3](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.12.3) 或更新版本。

保持 `bamboo serve` 运行，在另一个终端安装服务插件。

```sh
bamboo plugin install https://github.com/bigduu/Magpie/releases/download/v0.2.0/magpie-plugin-v0.2.0.tar.gz
```

Bamboo 用内置的鹊公钥校验安装包的 `.sig` 签名，选择对应平台的程序并管理服务重启。将[配置](#配置)保存到 Bamboo 数据目录下的 `plugin_service_config/magpie/config.json`。数据目录通常是 `~/.bamboo`。新装的插件会等待配置文件，每 30 秒检查一次。

<details>
<summary>通过 Homebrew、独立安装包或 Rust 自行运行</summary>

如果想自行管理进程，可以独立安装。Homebrew 支持 macOS 和 Linux x86_64。

```sh
brew tap bigduu/tap
brew install bigduu/tap/magpie
magpie --version
```

也可以从[发布页](https://github.com/bigduu/Magpie/releases/latest)下载 `magpie-v<version>-<target>.*` 压缩包，或从源码构建。

```sh
git clone https://github.com/bigduu/Magpie.git
cd Magpie
cargo build --release --locked
cargo test --locked
```

把配置保存到 `./magpie.json` 后执行以下命令。如果从源码构建，请把 `magpie` 换成 `./target/release/magpie`。

```sh
magpie --config ./magpie.json --check
magpie --config ./magpie.json
```

`--check` 会向 Bamboo 请求 `GET /api/v1/execute/defaults` 并显示当前模型。要验证机器人凭据和消息收发，请[发送第一条消息](#发送第一条消息)。

</details>

## 配置

1. **与 Bamboo 配对。** 给鹊单独配对一台设备。[配对接口](https://github.com/bigduu/Bamboo-agent/blob/dev/crates/app/bamboo-server/src/routes/agent.rs)返回的 `device_id` 和 `device_token` 分别填入 `bamboo.device_id` 和 `bamboo.token`。令牌只显示一次。

   <details>
   <summary>用访问密码或一次性配对码获取设备凭据</summary>

   使用已配对设备向 `POST /v2/pair/code` 申请一次性配对码。在本机用 Python 3 运行以下命令，根据提示输入配对码。输入时不会回显，请妥善保管返回的设备令牌。

   ```sh
   python3 -c 'import getpass, json; print(json.dumps({"code": getpass.getpass("Pairing: "), "label": "magpie"}))' |
     curl -fsS http://127.0.0.1:9562/v2/pair -H 'Content-Type: application/json' --data-binary @-
   ```

   如果服务器使用访问密码，把 Python 示例中的 `"code"` 改为 `"root_password"`，再根据提示输入密码。

   </details>

2. **选择机器人。** 只保留你使用的平台配置。Telegram 使用轮询，[飞书和 Lark](#飞书--lark-配置) 使用长连接，都无需公开 webhook 地址。
3. **指定谁能发消息。** 在 `allow_from` 里用字符串填写 Telegram 用户 ID 或飞书、Lark 的 `open_id`。空列表会拒绝所有发送者。

保存前替换示例中的占位符。文件里有明文密钥，在 Unix 上请用 `chmod 600` 限制文件访问权限。鹊会在同一目录保存会话映射，也请保护好该目录。

```json
{
  "bamboo": {
    "base_url": "http://127.0.0.1:9562",
    "device_id": "<device_id>",
    "token": "<device_token>"
  },
  "platforms": [
    {
      "type": "telegram",
      "token": "<机器人令牌>",
      "allow_from": ["<Telegram 用户 ID>"]
    },
    {
      "type": "feishu",
      "app_id": "<应用 ID>",
      "app_secret": "<应用密钥>",
      "domain": "feishu",
      "allow_from": ["<open_id>"]
    }
  ]
}
```

[配置文件的查找顺序](src/config.rs)依次是 `--config`、`$BAMBOO_PLUGIN_SERVICE_CONFIG`、`./magpie.json`。

## 发送第一条消息

私聊机器人，先发「这段对话的关键词是兰花」，再问「刚才的关键词是什么？」。检查同一个对话里能否收到「兰花」这个答案。

- `/status` 查看当前会话及忙闲状态。
- `/stop` 停止当前任务。
- `/new` 为当前聊天和发送者开启新会话。

如果机器人没有回复，检查 `allow_from` 中的发送者 ID，并在日志中查找 `user not in allow_from`。

## 飞书 / Lark 配置

1. 在[飞书开放平台](https://open.feishu.cn/app)或 [Lark 开发者平台](https://open.larksuite.com/app)创建企业自建应用。启用机器人，授予收发消息权限，复制 App ID 和 App Secret。
2. 选择长连接方式订阅 `im.message.receive_v1`。要用按钮回答提问和处理审批，再启用 `card.action.trigger`。也可以直接打字回复。
3. 两个平台都使用 `"type": "feishu"`。将 `domain` 设为 `feishu`、`lark` 或以 HTTPS 开头的服务地址。
4. 发布应用供组织内使用。如果不知道自己的 `open_id`，可以先留空允许列表，给机器人发送一条消息，从拒收日志中找到 `user_id`，填入配置后重启鹊。
5. 私聊机器人，或在群聊里 @ 它。回复使用文本卡片，不发送图片或文件。

## 工作原理

[消息桥接模块](src/bridge.rs)通过 Bamboo 的 [HTTP API](src/bamboo/client.rs) 和 [WebSocket 事件流](src/bamboo/stream.rs)收发消息。鹊[从 Bamboo 拆分出来](https://github.com/bigduu/Bamboo-agent/issues/477)，作为独立进程运行。名字取自七夕传说中的鹊桥。

[MIT 许可证](LICENSE)
