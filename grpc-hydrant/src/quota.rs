//! Limits on the subscriptions one subscriber and the connections one address may have open.

use {
    crate::log,
    std::{
        collections::HashMap,
        hash::Hash,
        net::IpAddr,
        sync::{Arc, Mutex, MutexGuard},
    },
};

/// The default for [`QuotaConfig::subscriptions`].
pub const DEFAULT_SUBSCRIPTIONS: usize = 1000;

/// A later version may add a variant: match it with a wildcard arm.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Enforcement {
    /// Log a line for each subscription over the limit and open it.
    #[default]
    Log,
    /// Refuse a subscription over the limit with `RESOURCE_EXHAUSTED`.
    Refuse,
}

/// The limits on subscriptions and connections. `default()` refuses nothing: a subscriber over [`subscriptions`](Self::subscriptions) is logged and served until [`enforcement`](Self::enforcement) is [`Enforcement::Refuse`], and connections have no limit.
///
/// A later version may add a setting: start from `default()` and change settings with the `with_` methods or by assigning the fields.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct QuotaConfig {
    /// The number of subscriptions one subscriber may have open at once before [`enforcement`](Self::enforcement) applies to one more. A subscriber is the peer's IP address, or the value of the `x-subscription-id` header when [`trust_subscription_id`](Self::trust_subscription_id) is set and the header is present. A stream with neither is not counted. Default [`DEFAULT_SUBSCRIPTIONS`].
    pub subscriptions: usize,
    /// What happens to a subscription over [`subscriptions`](Self::subscriptions). Default [`Enforcement::Log`].
    pub enforcement: Enforcement,
    /// The most connections one IP address may have open at once. One more is closed before it is served and counted in `hydrant_dropped_connections_total`. Default `usize::MAX`, which is no limit.
    pub connections_per_ip: usize,
    /// Count subscriptions by the `x-subscription-id` request header when it is present, not by address. Any client can send any id, so set it only where the clients are trusted to name themselves. Default false.
    pub trust_subscription_id: bool,
}

impl QuotaConfig {
    /// Sets [`subscriptions`](Self::subscriptions).
    pub fn with_subscriptions(self, subscriptions: usize) -> Self {
        Self {
            subscriptions,
            ..self
        }
    }

    /// Sets [`enforcement`](Self::enforcement).
    pub fn with_enforcement(self, enforcement: Enforcement) -> Self {
        Self {
            enforcement,
            ..self
        }
    }

    /// Sets [`connections_per_ip`](Self::connections_per_ip).
    pub fn with_connections_per_ip(self, connections_per_ip: usize) -> Self {
        Self {
            connections_per_ip,
            ..self
        }
    }

    /// Sets [`trust_subscription_id`](Self::trust_subscription_id).
    pub fn with_trust_subscription_id(self, trust_subscription_id: bool) -> Self {
        Self {
            trust_subscription_id,
            ..self
        }
    }
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            subscriptions: DEFAULT_SUBSCRIPTIONS,
            enforcement: Enforcement::default(),
            connections_per_ip: usize::MAX,
            trust_subscription_id: false,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Exceeded;

pub(crate) struct Quota<K> {
    limit: usize,
    counts: Arc<Mutex<HashMap<K, usize>>>,
}

impl<K> Clone for Quota<K> {
    fn clone(&self) -> Self {
        Self {
            limit: self.limit,
            counts: Arc::clone(&self.counts),
        }
    }
}

pub(crate) struct Permit<K: Hash + Eq> {
    quota: Quota<K>,
    key: K,
}

pub(crate) enum Fit<K: Hash + Eq> {
    Within(Permit<K>),
    Over(Permit<K>),
}

impl<K: Hash + Eq + Clone> Quota<K> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            counts: Arc::default(),
        }
    }

    fn counts(&self) -> MutexGuard<'_, HashMap<K, usize>> {
        self.counts.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn take(&self, key: K) -> Fit<K> {
        let mut counts = self.counts();
        let held = counts.entry(key.clone()).or_default();
        let within = *held < self.limit;
        *held += 1;
        drop(counts);
        let permit = Permit {
            quota: self.clone(),
            key,
        };
        if within {
            Fit::Within(permit)
        } else {
            Fit::Over(permit)
        }
    }
}

impl<K: Hash + Eq> Permit<K> {
    pub(crate) fn key(&self) -> &K {
        &self.key
    }
}

impl<K: Hash + Eq> Drop for Permit<K> {
    fn drop(&mut self) {
        let mut counts = self.quota.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(held) = counts.get_mut(&self.key) {
            *held -= 1;
            if *held == 0 {
                counts.remove(&self.key);
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Quotas {
    subscriptions: Quota<String>,
    enforcement: Enforcement,
    connections: Quota<IpAddr>,
    trust_subscription_id: bool,
}

impl Default for Quotas {
    fn default() -> Self {
        Self::new(&QuotaConfig::default())
    }
}

impl Quotas {
    pub(crate) fn new(config: &QuotaConfig) -> Self {
        Self {
            subscriptions: Quota::new(config.subscriptions),
            enforcement: config.enforcement,
            connections: Quota::new(config.connections_per_ip),
            trust_subscription_id: config.trust_subscription_id,
        }
    }

    pub(crate) fn trusts_subscription_id(&self) -> bool {
        self.trust_subscription_id
    }

    pub(crate) fn subscription(&self, subscriber: String) -> Result<Permit<String>, Exceeded> {
        match (
            self.subscriptions.take(subscriber.clone()),
            self.enforcement,
        ) {
            (Fit::Within(permit), _) => Ok(permit),
            (Fit::Over(_), Enforcement::Refuse) => Err(Exceeded),
            (Fit::Over(permit), Enforcement::Log) => {
                log::error(format!(
                    "subscriber {subscriber:?} over limit, not enforcing (limit: {})",
                    self.subscriptions.limit
                ));
                Ok(permit)
            }
        }
    }

    pub(crate) fn connection(
        &self,
        peer: Option<IpAddr>,
    ) -> Result<Option<Permit<IpAddr>>, Exceeded> {
        match peer.map(|ip| self.connections.take(ip)) {
            None => Ok(None),
            Some(Fit::Within(permit)) => Ok(Some(permit)),
            Some(Fit::Over(_)) => Err(Exceeded),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quotas(config: QuotaConfig) -> Quotas {
        Quotas::new(&config)
    }

    #[test]
    fn a_permit_counts_until_it_is_dropped() {
        let quota = Quota::new(1);

        let first = quota.take("a");
        assert!(matches!(quota.take("a"), Fit::Over(_)));
        assert!(matches!(quota.take("b"), Fit::Within(_)));
        drop(first);

        assert!(matches!(quota.take("a"), Fit::Within(_)));
        assert!(quota.counts().is_empty());
    }

    #[test]
    fn a_subscriber_over_the_limit_is_refused_only_when_enforced() {
        let enforced = quotas(QuotaConfig {
            subscriptions: 1,
            enforcement: Enforcement::Refuse,
            ..QuotaConfig::default()
        });
        let logged = quotas(QuotaConfig {
            subscriptions: 1,
            ..QuotaConfig::default()
        });

        let held = enforced.subscription("a".into()).unwrap();
        assert!(enforced.subscription("a".into()).is_err());
        drop(held);
        let _first = logged.subscription("a".into()).unwrap();

        assert!(enforced.subscription("a".into()).is_ok());
        assert!(logged.subscription("a".into()).is_ok());
    }

    #[test]
    fn connections_beyond_the_per_address_limit_are_refused_and_released_on_drop() {
        let quotas = quotas(QuotaConfig {
            connections_per_ip: 2,
            ..QuotaConfig::default()
        });
        let ip: IpAddr = [127, 0, 0, 1].into();

        let first = quotas.connection(Some(ip)).unwrap();
        let _second = quotas.connection(Some(ip)).unwrap();
        assert!(quotas.connection(Some(ip)).is_err());
        assert!(quotas.connection(Some([127, 0, 0, 2].into())).is_ok());
        assert!(quotas.connection(None).unwrap().is_none());
        drop(first);

        assert!(quotas.connection(Some(ip)).is_ok());
    }
}
