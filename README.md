# iOS Agent MCP

Run a local MCP server on your Mac so a coding agent can test an app on a real iPhone. The agent can discover connected iPhones and installed apps, launch an app, tap and swipe, inspect the screen, and read app logs.

## Install

Download `ios-agent-mcp-macos-arm64.tar.gz` from the repository’s **Releases** page on GitHub. The archive includes a standalone macOS Apple Silicon executable and this README.

```sh
mkdir -p "$HOME/.local/bin"
tar -xzf ios-agent-mcp-macos-arm64.tar.gz ios-agent-mcp
install -m 755 ios-agent-mcp "$HOME/.local/bin/ios-agent-mcp"
"$HOME/.local/bin/ios-agent-mcp" --version
```

To build from source on macOS, install stable Rust and the Xcode command-line tools. Clone the repository using the URL under **Code** on GitHub, then run:

```sh
cd ios-agent-mcp
cargo build --release --locked
mkdir -p "$HOME/.local/bin"
install -m 755 target/release/ios-agent-mcp "$HOME/.local/bin/ios-agent-mcp"
```

## Connect an agent

Use the `stdio` transport with a client running on the Mac that is connected to the iPhone. The client starts the executable when it connects.

**Codex CLI**

```sh
codex mcp add ios-agent -- "$HOME/.local/bin/ios-agent-mcp" stdio
```

**Claude Code**

```sh
claude mcp add --scope user --transport stdio ios-agent -- "$HOME/.local/bin/ios-agent-mcp" stdio
```

**Cursor and other clients that use `mcpServers`**

Add the following to your client’s MCP configuration. In Cursor, use `~/.cursor/mcp.json`. Replace the command with the absolute path to the installed executable.

```json
{
  "mcpServers": {
    "ios-agent": {
      "command": "/Users/YOUR_USERNAME/.local/bin/ios-agent-mcp",
      "args": ["stdio"]
    }
  }
}
```

**Streamable HTTP**

For clients that connect by URL, run the server and configure `http://127.0.0.1:7878/mcp` as the endpoint.

```sh
"$HOME/.local/bin/ios-agent-mcp" http
```

Use `--port 7879` to change the port and **Ctrl+C** to stop the server. The server listens on the Mac’s loopback interface.

## Set up the iPhone

1. Connect the iPhone to the Mac over USB, unlock it, and accept **Trust This Computer**.
2. For screenshots and UI control, enable **Developer Mode** in **Settings → Privacy & Security**. Enable **UI Automation** in Developer Settings if the option is present.
3. Open the [Appium WebDriverAgent](https://github.com/appium/WebDriverAgent) project in Xcode. Configure signing for `WebDriverAgentRunner`, select the runner scheme and your physical iPhone, then choose **Product → Test**. Keep the runner active while using the UI tools.

## Use the tools

| Tool | What it does |
| --- | --- |
| `list_devices` | Lists connected iPhones, their UDIDs, installed apps, and WebDriverAgent status. |
| `device_interact` | Launches or terminates an app, taps, swipes, types text, or presses Home through WebDriverAgent. |
| `get_screen_and_ui` | Captures a screenshot and optionally returns the accessibility tree. |
| `get_device_logs` | Starts collecting app logs or returns recent lines. Call it before reproducing the issue. |
| `get_proxy_setup_info` | Returns the connection settings for an explicitly configured app proxy. |
| `get_network_traffic` | Returns HTTP(S) requests captured by that proxy. |

Start with `list_devices`, then pass the selected `udid` and `bundle_id` to the other tools. To take a screenshot or interact with an app, bring it to the foreground using `device_interact` with `action: "launch_app"`. Coordinates use iOS points.

> Find my connected iPhone, open `com.example.myapp`, take a screenshot, and use the accessibility tree to verify that the sign-in screen is visible.

Build and install your app with Xcode or your framework’s development tools before using MCP. Use your toolchain for test suites, breakpoints, and stepping through source code.

## Optional HTTP(S) traffic capture

Add `--proxy-app MAC_IP:PORT,IPHONE_IP,UDID,BUNDLE_ID` to either `stdio` or `http` to enable a dedicated proxy for the selected iPhone and app. In stdio mode, put the flag and its value in your client’s `args` array after `stdio`.

Call `get_proxy_setup_info` for the connection settings and `get_network_traffic` for captured requests. The public CA certificate is written to `~/.ios-agent-mcp/ca/ca.cer` by default. Enable `--capture-bodies` to include payload previews during testing.
