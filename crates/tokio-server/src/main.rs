#![forbid(unsafe_code)]

mod transport;

fn main() -> std::process::ExitCode {
    let result = kv_store::Config::parse(std::env::args_os().skip(1)).and_then(transport::run);
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("kv-tokio-server: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}
