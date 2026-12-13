//! Measures the time from a publish to the end of the payload copy, on the same machine and over RDMA. Linux only.

#[cfg(target_os = "linux")]
mod clock;
#[cfg(target_os = "linux")]
mod command;
#[cfg(target_os = "linux")]
mod daemon;
#[cfg(target_os = "linux")]
mod export;
#[cfg(target_os = "linux")]
mod follow;
#[cfg(target_os = "linux")]
mod many;
#[cfg(target_os = "linux")]
mod mix;
#[cfg(target_os = "linux")]
mod samples;
#[cfg(target_os = "linux")]
mod stamp;

#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use clap::Parser;
    command::Bench::parse().run()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    println!("the hydrant-rdma latency bench runs on linux only");
}
