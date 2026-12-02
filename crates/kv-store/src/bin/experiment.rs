#![forbid(unsafe_code)]

fn main() -> std::process::ExitCode {
    match kv_store::run_experiment(std::env::args_os().skip(1)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("kv-experiment: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}
