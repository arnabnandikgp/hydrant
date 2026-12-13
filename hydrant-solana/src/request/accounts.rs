use {
    super::{Limits, Rejected, invalid, within_filters},
    crate::{
        filter::{AccountFilter, Criteria, Lamports, Memcmp, TxnSignature, hasher::KeySet},
        wire,
    },
    base64::{Engine, engine::general_purpose::STANDARD},
    bytes::Bytes,
    solana_pubkey::Pubkey,
    std::{collections::HashMap, sync::Arc},
    tonic::Status,
    yellowstone_grpc_proto::{
        cuckoo::CuckooFilter,
        geyser::{
            CuckooFilter as CuckooProto, CuckooHashAlgorithm, SubscribeRequestFilterAccounts,
            SubscribeRequestFilterAccountsFilter,
            SubscribeRequestFilterAccountsFilterLamports as LamportsProto,
            SubscribeRequestFilterAccountsFilterMemcmp as MemcmpProto,
            subscribe_request_filter_accounts_filter::Filter as Kind,
            subscribe_request_filter_accounts_filter_lamports::Cmp,
            subscribe_request_filter_accounts_filter_memcmp::Data,
        },
    },
};

const MAX_CRITERIA: usize = 4;
const MAX_NAME_BYTES: usize = 128;
const MAX_MEMCMP_BYTES: usize = 128;
const MAX_BASE58_CHARS: usize = 175;
const MAX_BASE64_CHARS: usize = 172;
const CUCKOO_ENTRIES_PER_BUCKET: u32 = 4;
const CUCKOO_FINGERPRINT_BITS: u32 = 16;
const CUCKOO_BUCKET_BYTES: u64 = 8;

pub fn filters(
    requested: &HashMap<String, SubscribeRequestFilterAccounts>,
    limits: &Limits,
) -> Result<Vec<Arc<AccountFilter>>, Status> {
    within_filters(requested.len(), limits.filters)?;
    let mut named: Vec<_> = requested.iter().collect();
    named.sort_by_key(|(name, _)| name.as_str());
    named
        .into_iter()
        .map(|(name, filter)| account_filter(name, filter, limits).map(Arc::new))
        .collect()
}

fn account_filter(
    name: &str,
    requested: &SubscribeRequestFilterAccounts,
    limits: &Limits,
) -> Result<AccountFilter, Status> {
    limits.admit(requested)?;
    let name = named(name)?;
    let accounts = pubkeys(&requested.account, limits.rejected_accounts)?;
    let owners = pubkeys(&requested.owner, limits.rejected_owners)?;
    Ok(AccountFilter {
        name,
        pubkeys: accounts,
        owners,
        cuckoo: (requested.cuckoo_accounts_filter.as_ref())
            .map(|proto| cuckoo(proto, limits))
            .transpose()?,
        criteria: Criteria {
            signature: match requested.nonempty_txn_signature {
                None => TxnSignature::Any,
                Some(true) => TxnSignature::Required,
                Some(false) => TxnSignature::Forbidden,
            },
            ..criteria(&requested.filters)?
        },
    })
}

fn cuckoo(proto: &CuckooProto, limits: &Limits) -> Result<Box<CuckooFilter<[u8; 32]>>, Status> {
    if limits.rejected_accounts.listed().is_some() {
        return Err(invalid(
            "cuckoo_accounts_filter is not allowed while accounts are rejected",
        ));
    }
    let max = limits.cuckoo_bytes;
    if proto.data.len() > max {
        return Err(invalid(format!(
            "cuckoo filter data too large, only {max} bytes allowed"
        )));
    }
    if proto.hash_algorithm != CuckooHashAlgorithm::SipHash as i32 {
        return Err(invalid("cuckoo filter hash algorithm must be SIP_HASH"));
    }
    if proto.entries_per_bucket != CUCKOO_ENTRIES_PER_BUCKET {
        return Err(invalid(format!(
            "cuckoo filter must have {CUCKOO_ENTRIES_PER_BUCKET} entries per bucket"
        )));
    }
    if proto.fingerprint_bits != CUCKOO_FINGERPRINT_BITS {
        return Err(invalid(format!(
            "cuckoo filter must have {CUCKOO_FINGERPRINT_BITS} fingerprint bits"
        )));
    }
    if !proto.bucket_count.is_power_of_two() {
        return Err(invalid("cuckoo filter bucket count must be a power of two"));
    }
    if u64::from(proto.bucket_count) * CUCKOO_BUCKET_BYTES != proto.data.len() as u64 {
        return Err(invalid(format!(
            "cuckoo filter data must be {CUCKOO_BUCKET_BYTES} bytes per bucket"
        )));
    }
    Ok(Box::new(CuckooFilter::from(proto)))
}

fn named(name: &str) -> Result<Bytes, Status> {
    match name.len() <= MAX_NAME_BYTES {
        true => Ok(wire::filter_name(name)),
        false => Err(invalid(format!(
            "oversized filter name (max allowed size {MAX_NAME_BYTES}), found {}",
            name.len()
        ))),
    }
}

fn pubkeys(encoded: &[String], rejected: Rejected) -> Result<KeySet<Pubkey>, Status> {
    encoded
        .iter()
        .map(|key| {
            let key = key.parse().map_err(invalid)?;
            rejected.refuse(&key).map(|()| key)
        })
        .collect()
}

fn criteria(requested: &[SubscribeRequestFilterAccountsFilter]) -> Result<Criteria, Status> {
    if requested.len() > MAX_CRITERIA {
        return Err(invalid(format!(
            "Too many filters provided; max {MAX_CRITERIA}"
        )));
    }
    let mut criteria = Criteria::default();
    for filter in requested {
        match &filter.filter {
            Some(Kind::Memcmp(memcmp)) => criteria.memcmp.push(memcmp_of(memcmp)?),
            Some(Kind::Datasize(size)) => {
                if criteria.datasize.replace(*size as usize).is_some() {
                    return Err(invalid("datasize used more than once"));
                }
            }
            Some(Kind::TokenAccountState(true)) => criteria.token_account = true,
            Some(Kind::TokenAccountState(false)) => {
                return Err(invalid("token_account_state only allowed to be true"));
            }
            Some(Kind::Lamports(LamportsProto { cmp })) => {
                criteria.lamports.push(lamports_of(cmp)?);
            }
            None => return Err(invalid("filter should be defined")),
        }
    }
    Ok(criteria)
}

fn memcmp_of(requested: &MemcmpProto) -> Result<Memcmp, Status> {
    let bytes = match &requested.data {
        Some(Data::Bytes(bytes)) => bytes.clone(),
        Some(Data::Base58(text)) if text.len() <= MAX_BASE58_CHARS => bs58::decode(text)
            .into_vec()
            .map_err(|_| invalid("invalid base58"))?,
        Some(Data::Base64(text)) if text.len() <= MAX_BASE64_CHARS => STANDARD
            .decode(text)
            .map_err(|_| invalid("invalid base64"))?,
        Some(_) => return Err(invalid("data too large")),
        None => return Err(invalid("data for memcmp should be defined")),
    };
    if bytes.len() > MAX_MEMCMP_BYTES {
        return Err(invalid("data too large"));
    }
    let offset = requested.offset as usize;
    if offset.checked_add(bytes.len()).is_none() {
        return Err(invalid("memcmp offset plus data length overflows"));
    }
    Ok(Memcmp { offset, bytes })
}

fn lamports_of(requested: &Option<Cmp>) -> Result<Lamports, Status> {
    match requested {
        Some(Cmp::Eq(bound)) => Ok(Lamports::Eq(*bound)),
        Some(Cmp::Ne(bound)) => Ok(Lamports::Ne(*bound)),
        Some(Cmp::Lt(bound)) => Ok(Lamports::Lt(*bound)),
        Some(Cmp::Gt(bound)) => Ok(Lamports::Gt(*bound)),
        None => Err(invalid("cmp for lamports should be defined")),
    }
}
