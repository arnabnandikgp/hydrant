use {
    crate::stamp::Stamp,
    hydrant::pin,
    rdma_hydrant::{ConnectError, Exporter, Pace, Remote},
    std::{
        error::Error,
        io::ErrorKind,
        net::SocketAddr,
        path::Path,
        thread,
        time::{Duration, Instant},
    },
};

const PATIENCE: Duration = Duration::from_secs(30);
const RETRY: Duration = Duration::from_millis(50);

pub fn run(dir: &Path, addr: SocketAddr, pace: Pace, cpu: usize) -> Result<(), Box<dyn Error>> {
    pin::current_thread(Some(cpu));
    Exporter::<Stamp>::bind(dir, addr)?.serve(pace)?;
    Ok(())
}

pub fn connect_when_exported(addr: SocketAddr) -> Result<Remote<Stamp>, Box<dyn Error>> {
    let started = Instant::now();
    loop {
        match Remote::connect(addr) {
            Err(error) if not_yet(&error) && waiting(started) => thread::sleep(RETRY),
            connected => return Ok(connected?),
        }
    }
}

fn not_yet(error: &ConnectError) -> bool {
    match error {
        ConnectError::NotServing => true,
        ConnectError::Io(error) => error.kind() == ErrorKind::ConnectionRefused,
        ConnectError::Mismatch(_) | ConnectError::Unauthenticated => false,
    }
}

fn waiting(started: Instant) -> bool {
    started.elapsed() < PATIENCE
}
