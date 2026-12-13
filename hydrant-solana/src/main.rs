//! The `hydrant-solana` daemon: it serves a validator's account updates over gRPC, through a shared journal and, built with the `rdma` feature, over RDMA, and a panic on any thread ends it with status 101 so that a supervisor restarts it.
use std::{
    env, panic,
    process::{self, ExitCode},
};

const PANIC_EXIT_STATUS: i32 = 101;

fn main() -> ExitCode {
    exit_on_panic();
    hydrant_solana::run(env::args().skip(1))
}

fn exit_on_panic() {
    let reporting = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        reporting(info);
        eprintln!("error: a thread panicked, exiting so that a supervisor restarts the daemon");
        process::exit(PANIC_EXIT_STATUS);
    }));
}

#[cfg(test)]
mod panics {
    use {
        super::*,
        std::{process::Command, thread},
        tokio::{runtime::Builder, task::JoinSet},
    };

    const CHILD: &str = "HYDRANT_PANIC_CHILD";
    const PANICKING_THREAD: &str = "thread";
    const PANICKING_TASK: &str = "task";

    #[test]
    fn child() {
        let Ok(kind) = env::var(CHILD) else { return };
        exit_on_panic();
        match kind.as_str() {
            PANICKING_THREAD => {
                let _ = thread::spawn(|| panic!("a shard lost its state")).join();
            }
            PANICKING_TASK => {
                let runtime = Builder::new_current_thread().build().unwrap();
                runtime.block_on(async {
                    let mut tasks = JoinSet::new();
                    tasks.spawn(async { panic!("a connection lost its state") });
                    let _ = tasks.join_next().await;
                });
            }
            _ => unreachable!(),
        }
    }

    fn run_child(kind: &str) -> process::Output {
        Command::new(env::current_exe().unwrap())
            .args(["--exact", "panics::child", "--nocapture"])
            .env(CHILD, kind)
            .output()
            .unwrap()
    }

    fn assert_exits_with_a_message(kind: &str) {
        let output = run_child(kind);

        assert_eq!(output.status.code(), Some(PANIC_EXIT_STATUS));
        assert!(String::from_utf8_lossy(&output.stderr).contains("a supervisor restarts"));
    }

    #[test]
    fn a_panic_on_any_thread_ends_the_process_with_a_message() {
        assert_exits_with_a_message(PANICKING_THREAD);
    }

    #[test]
    fn a_panic_in_a_task_ends_the_process_even_though_the_runtime_would_catch_it() {
        assert_exits_with_a_message(PANICKING_TASK);
    }
}
