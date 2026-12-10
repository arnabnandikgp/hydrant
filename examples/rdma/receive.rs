use {
    crate::event::Message,
    hydrant::{Received, Subscriber},
    rdma_hydrant::Remote,
    std::{error::Error, net::SocketAddr},
};

pub fn receive(server: SocketAddr) -> Result<(), Box<dyn Error>> {
    let mut subscriber = Subscriber::over(Remote::<Message>::connect(server)?);
    loop {
        match subscriber.next() {
            Received::Event { header, payload } => {
                println!("{} {}", header.id, payload.escape_ascii())
            }
            Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
            Received::Lapped { resume } => eprintln!("lapped, resume at {resume}"),
            Received::Idle => subscriber.park(),
            Received::Ended => return Ok(()),
        }
    }
}
