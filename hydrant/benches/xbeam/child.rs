//! Reader processes: the bench runs itself again as a reader, which prints `READY` once it has joined and `RESULT ...` when it stops.

use {
    crate::common::Tally,
    std::{
        io::{BufRead, BufReader, Write},
        process::{Child, ChildStdout, Command, Stdio},
        sync::Mutex,
    },
};

const READY: &str = "READY";

/// Every reader process this run started, for `--resources` to measure.
static PIDS: Mutex<Vec<u32>> = Mutex::new(Vec::new());

pub fn pids() -> Vec<u32> {
    PIDS.lock().unwrap().clone()
}

pub struct Children(Vec<(Child, BufReader<ChildStdout>)>);

impl Children {
    /// Starts one reader per argument list and returns once every one has joined.
    pub fn spawn(each: Vec<Vec<String>>) -> Self {
        let exe = std::env::current_exe().unwrap();
        let mut children = Self(Vec::new());
        for args in each {
            let mut child = Command::new(&exe)
                .args(args)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            PIDS.lock().unwrap().push(child.id());
            let stdout = BufReader::new(child.stdout.take().unwrap());
            children.0.push((child, stdout));
        }
        for (_, stdout) in &mut children.0 {
            let mut line = String::new();
            stdout.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), READY, "a reader did not join");
        }
        children
    }

    /// Waits for every reader to stop and returns what each saw.
    pub fn collect(mut self) -> Vec<Tally> {
        self.0
            .drain(..)
            .map(|(mut child, mut stdout)| {
                let mut line = String::new();
                stdout.read_line(&mut line).unwrap();
                child.wait().unwrap();
                Tally::decode(line.trim()).expect("a reader result")
            })
            .collect()
    }
}

impl Drop for Children {
    fn drop(&mut self) {
        for (child, _) in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub fn ready() {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{READY}").unwrap();
    out.flush().unwrap();
}

pub fn report(tally: &Tally) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{}", tally.encode()).unwrap();
    out.flush().unwrap();
}
