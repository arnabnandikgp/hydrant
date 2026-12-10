use {
    crate::event::Message,
    hydrant::Pumped,
    rdma_hydrant::{Exporter, Pace},
    std::{error::Error, net::SocketAddr, path::Path},
};

pub fn serve(
    events: &Path,
    share: &Path,
    listen: SocketAddr,
    pace: Pace,
) -> Result<(), Box<dyn Error>> {
    let _pumped = Pumped::shared::<Message>(events, share)?;
    Exporter::<Message>::bind(share, listen)?.serve(pace)?;
    Ok(())
}
