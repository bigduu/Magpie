# Magpie

[Install](#install) · [Config](#config) · [First message](#first-message) · [Releases](https://github.com/bigduu/Magpie/releases) · [简体中文](README.zh-CN.md)

**Talk to your Bamboo agent from Telegram, Feishu, or Lark.** Send a task from your phone, answer a question, and get the result in the same chat. [Bamboo](https://github.com/bigduu/Bamboo-agent) runs the task on your computer or server. Magpie connects the chat to that running agent.

![A user asks how to run tests, receives the command, then asks what --locked means.](docs/demos/chat-en.svg)

*Illustrated example. Magpie remembers the Bamboo session for each combination of platform, chat, and sender.*

## Install

Start with a running Bamboo server and a working model. [Magpie v0.2.0](https://github.com/bigduu/Magpie/releases/tag/v0.2.0) uses the Chat API and requires [Bamboo v2026.12.3](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.12.3) or later.

With `bamboo serve` running, install the service plugin from another terminal.

```sh
bamboo plugin install https://github.com/bigduu/Magpie/releases/download/v0.2.0/magpie-plugin-v0.2.0.tar.gz
```

Bamboo verifies the bundle's `.sig` with its built-in Magpie key, selects the platform binary, and manages restarts. Save the [configuration](#config) in `plugin_service_config/magpie/config.json` under your Bamboo data directory, normally `~/.bamboo`. A newly installed plugin waits for the file and checks again every 30 seconds.

<details>
<summary>Run independently with Homebrew, a binary, or Rust</summary>

Use this option if you manage the process yourself. Homebrew supports macOS and Linux x86_64.

```sh
brew tap bigduu/tap
brew install bigduu/tap/magpie
magpie --version
```

You can also download a `magpie-v<version>-<target>.*` archive from [Releases](https://github.com/bigduu/Magpie/releases/latest) or build from source.

```sh
git clone https://github.com/bigduu/Magpie.git
cd Magpie
cargo build --release --locked
cargo test --locked
```

After saving the config as `./magpie.json`, run these commands. For a source build, replace `magpie` with `./target/release/magpie`.

```sh
magpie --config ./magpie.json --check
magpie --config ./magpie.json
```

`--check` calls Bamboo's `GET /api/v1/execute/defaults` and prints the resolved model. To verify bot credentials and delivery, send a [first message](#first-message).

</details>

## Config

1. **Pair Magpie with Bamboo.** Use a dedicated device ID and token. The [pairing endpoint](https://github.com/bigduu/Bamboo-agent/blob/dev/crates/app/bamboo-server/src/routes/agent.rs) returns `device_id` and `device_token` once. Copy them into `bamboo.device_id` and `bamboo.token`.

   <details>
   <summary>Pair with an access password or a one-time code</summary>

   Use a paired device to request a single-use code via `POST /v2/pair/code`. On the local machine, run the following command with Python 3 and enter the code at the hidden prompt. Keep the returned device token private.

   ```sh
   python3 -c 'import getpass, json; print(json.dumps({"code": getpass.getpass("Pairing: "), "label": "magpie"}))' |
     curl -fsS http://127.0.0.1:9562/v2/pair -H 'Content-Type: application/json' --data-binary @-
   ```

   If your server uses an access password, replace `"code"` with `"root_password"` in the Python snippet and enter the password at the prompt.

   </details>

2. **Choose your bot.** Keep only the platform entries you need. Telegram uses polling. [Feishu and Lark](#feishulark-setup) use a long connection. Neither requires a public webhook.
3. **Allow specific senders.** Set `allow_from` to your Telegram user ID or Feishu/Lark `open_id`, as strings. An empty list blocks every sender.

Replace the placeholders before saving. The file holds plaintext secrets. On Unix, use `chmod 600` on the file and keep its directory private. Magpie saves the session map alongside it.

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
      "token": "<bot token>",
      "allow_from": ["<Telegram user ID>"]
    },
    {
      "type": "feishu",
      "app_id": "<app ID>",
      "app_secret": "<app secret>",
      "domain": "feishu",
      "allow_from": ["<open_id>"]
    }
  ]
}
```

[Config lookup order](src/config.rs) is `--config`, then `$BAMBOO_PLUGIN_SERVICE_CONFIG`, then `./magpie.json`.

## First message

Message your bot privately. Try “Remember the word orchid for this conversation.” Then ask “Which word did I give you?” and check that the reply comes back in the same chat.

- `/status` shows the current session and whether it is busy.
- `/stop` stops the current task.
- `/new` starts a fresh session for this chat and sender.

If the bot stays silent, check the sender ID in `allow_from` and look for `user not in allow_from` in the logs.

## Feishu/Lark setup

1. Create a custom app in [Feishu](https://open.feishu.cn/app) or [Lark](https://open.larksuite.com/app). Enable the bot, grant it permissions to receive and send messages, and copy its App ID and App Secret.
2. Subscribe to `im.message.receive_v1` over a long connection. Enable `card.action.trigger` to answer questions and approvals with buttons. Typed replies also work.
3. Use `"type": "feishu"` for both platforms. Set `domain` to `feishu`, `lark`, or an HTTPS base URL.
4. Publish the app to your organization. To find your `open_id`, send a message with an empty allowlist and check the rejected message's `user_id` in the logs. Add your ID and restart Magpie.
5. Message the bot directly or @mention it in a group. Replies use text cards without files or images.

## How it works

The [bridge](src/bridge.rs) uses Bamboo's [HTTP API](src/bamboo/client.rs) and [WebSocket stream](src/bamboo/stream.rs). The [original extraction](https://github.com/bigduu/Bamboo-agent/issues/477) made Magpie a separate process. Its name comes from *Queqiao*, the magpie bridge in the Qixi legend.

[MIT license](LICENSE)
