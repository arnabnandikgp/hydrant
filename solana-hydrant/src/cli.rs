use {
    crate::serve::Args,
    clap::CommandFactory,
    std::{iter, process::ExitCode},
};

pub fn run(args: impl Iterator<Item = String>) -> ExitCode {
    let program = Args::command().get_name().to_owned();
    let args = match Args::from_argv(iter::once(program).chain(args)) {
        Ok(args) => args,
        Err(refusal) => return refused(&refusal),
    };
    match args.run() {
        Ok(report) => {
            println!("{report:?}");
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
