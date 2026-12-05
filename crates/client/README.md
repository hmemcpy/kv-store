# Client API and console

`kv-client` is a standalone blocking TCP client. `kv-cli` is its line-oriented console, using clap for options and anyhow for error context. Neither depends on the server or validation crates; validation re-exports the client so its scenarios use the same implementation. The library returns `io::Result` and typed replies.

## Connect and issue commands

Within this repository, depend on `kv-client` with a Cargo path dependency to `crates/client`. The crate is not published to crates.io.

```rust,no_run
use kv_client::{Client, Reply};
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = Client::connect(
        "127.0.0.1:6379".parse()?,
        Duration::from_secs(5),
    )?;
    match client.set(b"greeting", b"hello")? {
        Reply::Ok => {}
        reply => return Err(format!("SET failed: {reply:?}").into()),
    }
    match client.get(b"greeting")? {
        Reply::Bulk(Some(value)) => println!("{value:?}"),
        Reply::Bulk(None) => println!("missing"),
        reply => return Err(format!("GET failed: {reply:?}").into()),
    }
    Ok(())
}
```

The connection address is an IP socket address (`SocketAddr`), including bracketed IPv6. Hostname resolution is left to the caller. Connections close on drop; `disconnect(self)` explicitly shuts down the socket. One connection requires exclusive mutable access. This is a blocking API, not an async client, connection pool or Redis command library.

| Operation | Contract |
| --- | --- |
| `Client::connect(address, timeout)` | Establish a TCP connection; timeout must be positive and representable |
| `set(key, value)` | Send binary bytes and wait for a reply; `Reply::Ok` means the server acknowledged its durable write |
| `get(key)` | Return `Bulk(Some(bytes))`, `Bulk(None)` for missing, or a server error |
| `request(&Command)` | Send an owned `Command::Get` or `Command::Set` and wait |
| `send(bytes)` / `read_reply()` | Low-level manual pipelining; consume one reply per command in order |
| `peek(timeout)` | Non-consuming readiness probe used by validation; a probe timeout leaves the stream usable |

Empty keys and values are supported. `Bulk(Some(vec![]))` is distinct from `Bulk(None)`. The shared `kv-protocol` crate derives Serde traits on its request and response enums and provides a custom RESP2 codec for them. Replies have a 64-byte header bound and 64 MiB value bound, matching the server's hard value limit rather than its lower default SET admission limit. `Command::encode()` returns `io::Result<Vec<u8>>`.

### Failures never trigger automatic retries

`Ok(Reply::Error(message))` means a complete server error reply was received, not that SET succeeded. It includes refusal codes such as `ERR BUSY` and the distinct `ERR OUTCOME_UNKNOWN`. A complete error frame does not itself make the client unusable, although the server may close after certain errors.

`Err(io::Error)` means a transport, timeout or framing failure. The client closes and marks that connection unusable, including when it had already read part of a reply. Further send/read operations fail with `NotConnected`. This prevents a delayed or buffered response being mistaken for a later command's response. It does **not** prove an unacknowledged SET failed to commit. Reconnect explicitly and decide how the application handles uncertainty; automatic replay can overwrite newer data.

The configured timeout applies separately to connection establishment, each complete send, and each complete reply read. A request can therefore take approximately twice that timeout after connection. Console input has no client-side idle timeout, but the server's existing connection deadline still applies while the user thinks.

The end-to-end demo uses the blocking server. It defaults to a five-second idle/request deadline; for human console sessions, use a longer deadline and bind to the console's address:

```sh
cargo run -p kv-store --bin kv-server -- --data-dir ./data --bind 127.0.0.1:6379 --io-timeout-ms 60000
```

This allows up to a minute to type each command. It changes that server invocation only, not the default or the client's response timeout.

Manual pipelining does not change server scheduling or acknowledgement rules. Do not mix outstanding low-level requests with `get`, `set` or `request` until their replies are drained. Use bounded batches: writing an unlimited pipeline before reading can fill both peers' socket buffers.

## Console syntax

```sh
cargo run -p kv-client --bin kv-cli -- --addr 127.0.0.1:6379 --timeout-ms 5000
```

Defaults are `127.0.0.1:6379` and 5,000 milliseconds. Use `--help` or `--version` without starting a server. Options accept both `--addr IP:PORT` and `--addr=IP:PORT` forms; the timeout must be positive. The console connects once and accepts:

- `GET key`
- `SET key value`
- `HELP`
- `QUIT` or `EXIT` (or EOF)

Command names are case-insensitive. Spaces separate arguments unless inside single or double quotes. Both quoting styles support `\\`, `\'`, `\"`, `\n`, `\r`, `\t`, `\0` and exactly two hexadecimal digits after `\x`. The same escapes work outside quotes. Unescaped text is sent as its input bytes, including UTF-8. There is no variable expansion, shell execution or multiline continuation. Each input line is limited to 8 MiB including its newline; server key/value admission limits still apply.

```text
kv> SET "two words" "line one\nline two"
OK
kv> GET "two words"
"line one\nline two"
kv> SET "" ""
OK
kv> GET ""
""
kv> SET binary "\0\xff"
OK
kv> GET binary
"\0\xff"
kv> GET absent
(nil)
```

Values print in quotes. Control bytes, non-ASCII bytes, backslashes and double quotes are escaped, so binary values cannot inject terminal controls. Server error text is escaped too. Syntax errors and complete server errors print `(error)` and leave the console running.

When an interactive command loses its reply because of a network or protocol failure, the console reports the failure and returns to a disconnected prompt. The next GET or SET attempts to connect once before sending. If the connection attempt fails, that command is skipped and the prompt stays open. Failed commands are never replayed. Only a SET that fails during a send or reply read warns that the write may have committed.

With redirected input or output, a network or protocol failure ends the session with status 1. A startup connection failure or oversized console input also exits with status 1. Invalid startup options exit with clap's status 2. Normal EOF or QUIT exits with status 0.

Prompts and the connection banner appear only when both stdin and stdout are terminals. Redirected input works without prompts:

```sh
printf 'SET greeting "hello world"\nGET greeting\n' | \
  cargo run -q -p kv-client --bin kv-cli -- --addr 127.0.0.1:6379
```

The console uses the terminal's ordinary line input. Command history, completion, TLS/authentication and async client operations are not included.
