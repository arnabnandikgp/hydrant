use {
    crate::event::Message,
    hydrant::Publisher,
    std::{error::Error, path::Path, thread, time::Duration},
};

const PUBLISH_PERIOD: Duration = Duration::from_millis(100);

pub fn publish(events: &Path) -> Result<(), Box<dyn Error>> {
    let mut publisher = Publisher::<Message>::create(events)?;
    for id in 0..u64::MAX {
        publisher
            .publish(&Message { id }, format!("message {id}").as_bytes())
            .ok();
        thread::sleep(PUBLISH_PERIOD);
    }
    Ok(())
}
