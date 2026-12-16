use std::collections::{BTreeMap, HashSet};

use super::check::Check;
use crate::{account::Account, chain::Validator};

/// What the monitor tells about the current set.
#[derive(Debug)]
pub struct Report {
    pub ss58_prefix: u16,
    /// The last check of each validator, `None` until its first.
    pub validators: BTreeMap<Account, Option<Check>>,
}

impl Report {
    pub fn new(ss58_prefix: u16, validators: &[Validator]) -> Self {
        let validators = validators
            .iter()
            .map(|validator| (validator.account, None))
            .collect();

        Self { ss58_prefix, validators }
    }

    /// A validator new to the set comes unchecked, one that left the set goes, and the others keep
    /// their last checks.
    pub fn update(&mut self, validators: &[Validator]) {
        let accounts: HashSet<_> = validators
            .iter()
            .map(|validator| validator.account)
            .collect();

        self.validators
            .retain(|account, _| accounts.contains(account));

        for account in accounts {
            self.validators.entry(account).or_insert(None);
        }
    }

    /// A check that ends after its validator left the set is dropped, so that it does not bring the
    /// validator back.
    pub fn set_check(&mut self, account: Account, check: Check) {
        if let Some(last) = self.validators.get_mut(&account) {
            *last = Some(check);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use time::OffsetDateTime;

    use super::Report;
    use crate::{
        account::Account, chain::Validator, monitor::check::Check, network::Reachability,
        record::RecordStatus,
    };

    fn account(index: u8) -> Account {
        Account::Id32([index; 32])
    }

    fn validators(indices: &[u8]) -> Vec<Validator> {
        indices
            .iter()
            .map(|&index| Validator {
                account: account(index),
                authority_discovery_key: [index; 32],
            })
            .collect()
    }

    fn check() -> Check {
        Check {
            record: RecordStatus::Found,
            ipv4: Reachability::Reachable,
            ipv6: Reachability::NoPublicAddresses,
            peer_ids: BTreeSet::new(),
            checked_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    /// Each validator in the report, and whether it was checked.
    fn checked(report: &Report) -> Vec<(Account, bool)> {
        report
            .validators
            .iter()
            .map(|(account, check)| (*account, check.is_some()))
            .collect()
    }

    #[test]
    fn newcomer_is_unchecked_and_the_others_keep_their_checks() {
        let mut report = Report::new(0, &validators(&[0, 1]));
        report.set_check(account(0), check());

        report.update(&validators(&[0, 2]));
        assert_eq!(checked(&report), [(account(0), true), (account(2), false)]);
    }

    #[test]
    fn check_that_ends_after_its_validator_left_is_dropped() {
        let mut report = Report::new(0, &validators(&[0]));
        report.update(&validators(&[1]));

        report.set_check(account(0), check());
        assert_eq!(checked(&report), [(account(1), false)]);
    }
}
