use {clap::Parser, std::env};

const CARGO_BENCH_FLAG: &str = "--bench";

pub fn parse<T: Parser>() -> T {
    T::parse_from(env::args().filter(|arg| arg != CARGO_BENCH_FLAG))
}
