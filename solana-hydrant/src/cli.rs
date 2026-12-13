use {
    crate::serve::Args,
    clap::CommandFactory,
    std::{iter, process::ExitCode},
};

/// Runs the daemon with the command-line arguments `args`, without the program name, and returns when it has stopped.
///
/// It blocks the calling thread while the daemon serves: until SIGINT or SIGTERM, the end of a capture, or an error.
/// It blocks those two signals on the calling thread and takes them on a thread of its own.
/// On a clean stop it prints the serve report to standard output, and the RDMA exporter's on a line of its own when it ran one, and returns `SUCCESS`. On an error it prints `error: ` and the error to standard error and returns `FAILURE`.
/// Arguments clap refuses are answered with clap's message and exit code, which is 0 for `--help`.
/// The flags are listed by `--help` and described in `solana-hydrant/docs/running.md`.
pub fn run(args: impl Iterator<Item = String>) -> ExitCode {
    let program = Args::command().get_name().to_owned();
    let args = match Args::from_argv(iter::once(program).chain(args)) {
        Ok(args) => args,
        Err(refusal) => return refused(&refusal),
    };
    match args.run() {
        Ok(stopped) => {
            println!("{stopped}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn refused(refusal: &clap::Error) -> ExitCode {
    let _ = refusal.print();
    ExitCode::from(u8::try_from(refusal.exit_code()).unwrap_or(u8::MAX))
}
