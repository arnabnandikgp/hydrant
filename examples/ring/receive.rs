use {
    crate::event::Message,
    hydrant::{Received, Receiver},
    std::{error::Error, path::Path},
};

pub fn receive(events: &Path) -> Result<(), Box<dyn Error>> {
    let mut receiver = Receiver::<Message>::open(events)?;
    loop {
        match receiver.next() {
            Received::Event { header, payload } => {
                println!("{} {}", header.id, payload.escape_ascii())
            }
            Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
            Received::Lapped { resume } => eprintln!("lapped, resume at {resume}"),
            Received::Idle => receiver.park(),
            Received::Ended => return Ok(()),
        }
    }
}
