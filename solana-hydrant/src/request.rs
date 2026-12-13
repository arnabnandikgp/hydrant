mod accounts;

use {
    crate::{filter::DataSlice, subscription::Subscription},
    hydrant_grpc::protocol::Selects,
    solana_pubkey::Pubkey,
    tonic::Status,
    yellowstone_grpc_proto::geyser::{
        CommitmentLevel, SubscribeRequest, SubscribeRequestFilterAccounts,
    },
};

#[derive(Debug)]
pub enum Request {
    Ping(i32),
    Subscribe(Subscribe),
}

pub type Subscribe = hydrant_grpc::protocol::Subscribe<Subscription>;

pub fn invalid(reason: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("failed to create filter: {reason}"))
}

pub fn unsupported(reason: impl std::fmt::Display) -> Status {
    Status::unimplemented(format!("hydrant serves account updates only: {reason}"))
}

pub const DEFAULT_MAX_FILTERS: usize = 128;
pub const DEFAULT_MAX_DATA_SLICES: usize = usize::MAX;
pub const DEFAULT_MESSAGE_BYTES: usize = 4 << 20;
pub const DEFAULT_MAX_CUCKOO_BYTES: usize = 1 << 20;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum MatchAll {
    #[default]
    #[value(name = "allow")]
    Allowed,
    #[value(name = "forbid")]
    Forbidden,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Rejected(&'static [Pubkey]);

impl Rejected {
    pub fn listing(pubkeys: Vec<Pubkey>) -> Self {
        Self(Box::leak(pubkeys.into_boxed_slice()))
    }

    pub fn listed(self) -> Option<Self> {
        (!self.0.is_empty()).then_some(self)
    }

    pub fn contains(&self, pubkey: &Pubkey) -> bool {
        self.0.contains(pubkey)
    }

    pub fn refuse(&self, key: &Pubkey) -> Result<(), Status> {
        match self.contains(key) {
            true => Err(invalid(format!("Pubkey {key} in filters is not allowed"))),
            false => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub filters: usize,
    pub data_slices: usize,
    pub message_bytes: usize,
    pub cuckoo_bytes: usize,
    pub match_all: MatchAll,
    pub account_keys: usize,
    pub owner_keys: usize,
    pub rejected_accounts: Rejected,
    pub rejected_owners: Rejected,
}

impl hydrant_grpc::protocol::Limits for Limits {
    fn message_bytes(&self) -> usize {
        self.message_bytes
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            filters: DEFAULT_MAX_FILTERS,
            data_slices: DEFAULT_MAX_DATA_SLICES,
            message_bytes: DEFAULT_MESSAGE_BYTES,
            cuckoo_bytes: DEFAULT_MAX_CUCKOO_BYTES,
            match_all: MatchAll::default(),
            account_keys: usize::MAX,
            owner_keys: usize::MAX,
            rejected_accounts: Rejected::default(),
            rejected_owners: Rejected::default(),
        }
    }
}

impl Limits {
    pub fn admit(&self, filter: &SubscribeRequestFilterAccounts) -> Result<(), Status> {
        if self.match_all == MatchAll::Forbidden && selects_everything(filter) {
            return Err(invalid(
                "Subscribe on full stream with `any` is not allowed, at least one filter required",
            ));
        }
        within_pubkeys(filter.account.len(), self.account_keys)?;
        within_pubkeys(filter.owner.len(), self.owner_keys)
    }
}

pub fn within_filters(len: usize, max: usize) -> Result<(), Status> {
    match len <= max {
        true => Ok(()),
        false => Err(invalid(format!(
            "Max amount of filters/data_slices reached, only {max} allowed"
        ))),
    }
}

fn within_pubkeys(len: usize, max: usize) -> Result<(), Status> {
    match len <= max {
        true => Ok(()),
        false => Err(invalid(format!(
            "Max amount of Pubkeys reached, only {max} allowed"
        ))),
    }
}

fn selects_everything(filter: &SubscribeRequestFilterAccounts) -> bool {
    filter.account.is_empty() && filter.owner.is_empty() && filter.cuckoo_accounts_filter.is_none()
}

pub fn parse(request: SubscribeRequest, limits: &Limits) -> Result<Request, Status> {
    let filters = accounts::filters(&request.accounts, limits)?;
    let commitment = commitment(request.commitment)?;
    let slice = DataSlice::parse(&request.accounts_data_slice, limits.data_slices)?;
    if let Some(ping) = request.ping {
        return Ok(Request::Ping(ping.id));
    }
    reject_other_streams(&request)?;
    require_processed(commitment)?;
    Ok(Request::Subscribe(Subscribe {
        subscription: Subscription::new(filters, slice)
            .since(request.from_slot.unwrap_or_default()),
        from: request.from_slot,
    }))
}

fn reject_other_streams(request: &SubscribeRequest) -> Result<(), Status> {
    let populated: Vec<&str> = [
        ("slots", request.slots.len()),
        ("transactions", request.transactions.len()),
        ("transactions_status", request.transactions_status.len()),
        ("blocks", request.blocks.len()),
        ("blocks_meta", request.blocks_meta.len()),
        ("entry", request.entry.len()),
        ("block_footer", request.block_footer.len()),
    ]
    .into_iter()
    .filter_map(|(name, len)| (len != 0).then_some(name))
    .collect();
    if populated.is_empty() {
        Ok(())
    } else {
        Err(unsupported(format!(
            "{} not supported",
            populated.join(", ")
        )))
    }
}

fn commitment(raw: Option<i32>) -> Result<CommitmentLevel, Status> {
    let raw = raw.unwrap_or(CommitmentLevel::Processed as i32);
    CommitmentLevel::try_from(raw)
        .map_err(|_| invalid(format!("failed to create CommitmentLevel from {raw}")))
}

fn require_processed(commitment: CommitmentLevel) -> Result<(), Status> {
    match commitment {
        CommitmentLevel::Processed => Ok(()),
        other => Err(unsupported(format!(
            "commitment {} not supported, only processed",
            other.as_str_name()
        ))),
    }
}
