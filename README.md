# Crestron TCP/IP Client (`CrestronTCPClient`)

A persistent, auto-reconnecting TCP/IP socket client library for Crestron control processors, designed to prevent silent socket dropouts and simplify line-delimited or raw ASCII/hex IP device control in SIMPL+ and SIMPL Windows.

## Features
- **Persistent Connection Management:** Automatically detects dropped sockets and handles clean reconnection backoff without hanging SIMPL+ threads.
- **Thread-Safe Send & Receive:** Synchronized socket lifecycle and buffer handling for reliable two-way communication with IP-controlled AV gear (receivers, displays, DSPs, lighting hubs, and media players).
- **Flexible Framing & Delimiters:** Supports delimiter-based message parsing (e.g., `\r`, `\n`, `\r\n`) as well as raw passthrough payloads.
- **Real-Time Status & Diagnostics:** Exposes connection state feedback, socket status codes, and optional debug logging for troubleshooting in SIMPL Debugger.

## Repository Structure
- `src/` — SIMPL# C# library source code and Visual Studio solution/project files.
- `simpl/` — SIMPL+ wrapper module (`.usp`), demo/test program (`.smw`), and precompiled `.zip` distribution package.
- `docs/` — Module signal/parameter reference and build instructions.

## Installation
1. Download the archive from the `simpl/` directory (or the [**Releases**](../../releases) tab).
2. Extract the `.clz` and `.usp` files into your SIMPL Windows project directory (or your `Usrsplus` folder).
3. Add the SIMPL+ TCP Client wrapper to your program, configure the target `IPAddress` and `Port`, and pulse `Connect` (or hold high for persistent auto-reconnect).
4. See `docs/` or the module F1 help (`#HELP_BEGIN`) for full signal and parameter details.

## License
Distributed under the MIT License. See `LICENSE` for details.