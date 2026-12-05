# Client API and console

`kv-client` is a blocking TCP client for GET and SET. The `kv-cli` console and the server tests both use it.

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

Pass a `SocketAddr` to connect, or resolve a hostname first. Use brackets around an IPv6 address when writing it with a port. A connection closes when you drop it or call `disconnect(self)`. Each request needs exclusive mutable access to the connection.

| Operation | Contract |
| --- | --- |
| `Client::connect(address, timeout)` | Establish a TCP connection; timeout must be positive and representable |
| `set(key, value)` | Send binary bytes and wait for a reply; `Reply::Ok` means the server acknowledged its durable write |
| `get(key)` | Return `Bulk(Some(bytes))`, `Bulk(None)` for missing, or a server error |
| `request(&Command)` | Send an owned `Command::Get` or `Command::Set` and wait |
| `send(bytes)` / `read_reply()` | Low-level manual pipelining; consume one reply per command in order |
| `peek(timeout)` | Non-consuming readiness probe used by validation; a probe timeout leaves the stream usable |

Empty keys and values are allowed. An empty value is `Bulk(Some(vec![]))` and a missing key is `Bulk(None)`. The client and server share the RESP2 codec in `kv-protocol`. Replies allow headers up to 64 bytes and values up to 64 MiB, the biggest value the server can store. `Command::encode()` returns `io::Result<Vec<u8>>`.

### Failures never trigger automatic retries

`Ok(Reply::Error(message))` is a complete error reply from the server. `ERR BUSY` means the server refused the request. `ERR OUTCOME_UNKNOWN` means the write may have committed. The connection may still be open after an error reply.

The API returns `Err(io::Error)` for local failures. If sending or reading fails, the library shuts down that socket. Later sends or reads return `NotConnected`, so a partial or delayed reply cannot be read as the reply to a new command. Open a new connection to continue. If a SET lost its reply, sending it again could overwrite a newer value.

The timeout applies separately to connecting, sending the whole command, and reading the whole reply. A request can take about twice that timeout after connecting. The console waits for input indefinitely. The server can close an idle connection.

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

Defaults are `127.0.0.1:6379` and 5,000 milliseconds. Use `--help` or `--version` without starting a server. Options accept both `--addr IP:PORT` and `--addr=IP:PORT` forms; the timeout must be positive. The console connects at startup and accepts the following commands.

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

If a send or reply read fails in a terminal, the console shows `kv (disconnected)>`. The next GET or SET tries to connect once before sending. If the server is still down, the console says the command was never sent and keeps the prompt open. It never resends a failed command. A SET that fails during send or reply handling warns that the write may have committed.

With redirected input or output, a network or protocol failure ends the session with status 1. A startup connection failure or oversized console input also exits with status 1. Invalid startup options exit with clap's status 2. Normal EOF or QUIT exits with status 0.

Prompts and the connection banner appear only when both stdin and stdout are terminals. Redirected input works without prompts:

```sh
printf 'SET greeting "hello world"\nGET greeting\n' | \
  cargo run -q -p kv-client --bin kv-cli -- --addr 127.0.0.1:6379
```

The console uses the terminal's ordinary line input. Command history, completion, TLS/authentication and async client operations are not included.
