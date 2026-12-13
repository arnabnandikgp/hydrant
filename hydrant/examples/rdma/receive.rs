use {
    crate::event::Message,
    hydrant::{Received, Subscriber},
    rdma_hydrant::{Remote, Secret},
    std::{error::Error, net::SocketAddr},
};

pub fn receive(server: SocketAddr, secret: Option<Secret>) -> Result<(), Box<dyn Error>> {
    let mut dialing = Remote::<Message>::dialing(server);
    if let Some(secret) = &secret {
        dialing = dialing.secret(secret);
    }
    let mut subscriber = Subscriber::over(dialing.connect()?);
    loop {
        match subscriber.next() {
            Received::Event { header, payload } => {
                println!("{} {}", header.id, payload.escape_ascii())
            }
            Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
            Received::Lapped {
                resume: Some(position),
            } => eprintln!("lapped, resume at {position}"),
            Received::Lapped { resume: None } => eprintln!("lapped, no position to resume from"),
            Received::Idle => subscriber.park(),
            Received::Ended => return Ok(()),
        }
    }
}
