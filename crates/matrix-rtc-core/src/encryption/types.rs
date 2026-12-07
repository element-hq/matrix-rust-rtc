// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

// GNU Affero General License for more details.

//! Types for the encryption module.
//!
//! This module defines the data structures used for managing encryption keys
//! in Matrix RTC sessions as specified in MSC4143.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use lru::LruCache;

use secrecy::{SecretSlice, SecretString};

/// Unique identifier for a participant's device in an RTC session.
///
/// MSC4143 uses `member_id` as the globally unique identifier for a participation
/// instance. This struct tracks the user, device, and member IDs for a participant.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ParticipantDeviceInfo {
    /// Matrix user ID of the participant
    pub user_id: String,
    /// Device ID of the participant
    pub device_id: String,
    /// The `member.id` from the `m.rtc.member` event (MSC4143)
    /// This is globally unique per member instance
    pub member_id: String,
    /// When this participation began, where the dialect states it.
    ///
    /// `None` under native MSC4143, whose `member_id` is fresh per join. The
    /// pre-sticky Element Call dialect reuses `{user}:{device}` as the member
    /// id across joins, and this timestamp is then what tells two joins by the
    /// same device apart — see [`Self::same_join`].
    pub membership_ts: Option<u64>,
}

impl ParticipantDeviceInfo {
    /// Creates a map key for this participant using the member_id.
    ///
    /// MSC4143 uses member_id as the primary key for participants.
    pub fn map_key(&self) -> String {
        self.member_id.clone()
    }

    /// Whether `other` is the same *join*, not merely the same member id.
    ///
    /// Key bookkeeping must compare participations by
    /// `(user_id, member_id, membership_ts)`. The user, for the reason given on
    /// [`MemberRef`]. The timestamp, because under the pre-sticky Element Call
    /// dialect a device that leaves and rejoins comes back under the member id
    /// it had before, with a fresh session holding no keys — matching without it
    /// would read the return as "already holds the key" and never send it (the
    /// js-sdk compares `membershipTs` the same way).
    pub fn same_join(&self, other: &ParticipantDeviceInfo) -> bool {
        self.user_id == other.user_id
            && self.member_id == other.member_id
            && self.membership_ts == other.membership_ts
    }
}

/// What identifies a member event where keys are concerned: who published it
/// and under which `member_id`.
///
/// Never the id alone: it is content, and any room member can publish a
/// membership that reuses another's. The sender is authenticated, so the pair
/// cannot be claimed by someone else.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MemberRef {
    /// The user that published the member event.
    pub sender: String,
    /// The `member_id` in it.
    pub member_id: String,
}

impl MemberRef {
    pub fn new(sender: impl Into<String>, member_id: impl Into<String>) -> Self {
        Self {
            sender: sender.into(),
            member_id: member_id.into(),
        }
    }
}

/// Authenticated provenance of an inbound `m.rtc.encryption_key` to-device
/// message.
///
/// MSC4143 requires the recipient to check the message against the sender's
/// `m.rtc.member` event, so the core needs to know who actually sent it. That
/// is only knowable from Olm decryption metadata, which the host supplies —
/// nothing in the message content is trustworthy for this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyOrigin {
    /// The message arrived Olm-encrypted; these values come from the
    /// decryption metadata, not from the payload.
    Encrypted {
        /// User the message was decrypted as coming from.
        sender_user_id: String,
        /// Device the message was decrypted as coming from, when the host
        /// could determine it.
        sender_device_id: Option<String>,
        /// Whether the client confirms the sender (MSC4153).
        sender_is_confirmed: bool,
    },
    /// The message arrived in the clear, so it has no authenticated sender.
    Cleartext,
}

impl KeyOrigin {
    /// The authenticated sender, when there is one.
    pub fn sender_user_id(&self) -> Option<&str> {
        match self {
            Self::Encrypted { sender_user_id, .. } => Some(sender_user_id),
            Self::Cleartext => None,
        }
    }
}

/// Why an inbound `m.rtc.encryption_key` message was discarded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyRejection {
    /// Sent in cleartext, so the sender cannot be authenticated (MSC4143).
    Cleartext,
    /// The client does not confirm the sender (MSC4153).
    SenderNotConfirmed,
    /// The message names a different room than this session's.
    RoomMismatch {
        /// The `room_id` carried in the message.
        claimed: String,
    },
    /// The sender does not match the one on the member event it claims.
    SenderMismatch {
        /// The user the member event was sent by.
        expected: String,
        /// The user that actually sent the key.
        actual: String,
    },
    /// The member event names no sending device, so the required match cannot
    /// be performed at all. Not expected in practice for an encrypted member
    /// event — Olm messages carry the sender's device keys.
    UnverifiableDevice,
    /// The sending device does not match the one that sent the member event.
    DeviceMismatch {
        /// The device the member event was encrypted by.
        expected: String,
        /// The device that actually sent the key, if known.
        actual: Option<String>,
    },
}

impl std::fmt::Display for KeyRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cleartext => write!(f, "sent in cleartext"),
            Self::SenderNotConfirmed => write!(f, "the client does not confirm the sender"),
            Self::UnverifiableDevice => write!(
                f,
                "the member event names no sending device to check this against"
            ),
            Self::RoomMismatch { claimed } => write!(f, "claims a different room ({claimed})"),
            Self::SenderMismatch { expected, actual } => {
                write!(
                    f,
                    "sent by {actual}, but the member event is from {expected}"
                )
            }
            Self::DeviceMismatch { expected, actual } => write!(
                f,
                "sent by device {}, but the member event came from {expected}",
                actual.as_deref().unwrap_or("<unknown>")
            ),
        }
    }
}

/// An inbound `m.rtc.encryption_key` message, with the provenance needed to
/// decide whether to trust it.
#[derive(Clone, Debug)]
pub struct ReceivedEncryptionKey {
    /// How the message reached us, and from whom.
    pub origin: KeyOrigin,
    /// The `room_id` carried in the message content.
    pub room_id: String,
    /// The `member_id` carried in the message content, naming the sender's
    /// `m.rtc.member` event.
    pub member_id: String,
    /// The key material, encoded per the message's `format`.
    pub key_b64: SecretString,
    /// The rolling key index (0-255).
    pub key_index: u8,
}

/// An inbound key whose `m.rtc.member` event has not arrived yet, held with the
/// provenance needed to verify it once the membership shows up.
#[derive(Clone, Debug)]
pub(crate) struct PendingInboundKey {
    pub key: InboundEncryptionKey,
    pub origin: KeyOrigin,
}

/// Most keys held for one sender while their member events are unknown.
pub(crate) const PENDING_KEYS_PER_SENDER: usize = 8;
/// Most senders whose keys are held.
pub(crate) const PENDING_KEY_SENDERS: usize = 512;

/// Keys waiting for their member event, bounded.
///
/// Anyone who can open an Olm session with us can send keys naming members we
/// have never seen. Each sender gets its own LRU, so one sender's flood only
/// evicts its own keys, and the senders are themselves an LRU, so the least
/// recently active one goes when a new one arrives with the table full.
#[derive(Debug)]
pub(crate) struct PendingKeys {
    by_sender: LruCache<String, LruCache<(String, u8), PendingInboundKey>>,
}

impl Default for PendingKeys {
    fn default() -> Self {
        Self {
            by_sender: LruCache::new(capacity(PENDING_KEY_SENDERS)),
        }
    }
}

fn capacity(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("a pending-key capacity is not zero")
}

impl PendingKeys {
    pub fn is_empty(&self) -> bool {
        self.by_sender.is_empty()
    }

    pub fn len(&self) -> usize {
        self.by_sender.iter().map(|(_, keys)| keys.len()).sum()
    }

    /// Every held key, oldest sender first and each sender's oldest first.
    pub fn take(&mut self) -> Vec<PendingInboundKey> {
        let mut taken = Vec::new();
        while let Some((_, mut keys)) = self.by_sender.pop_lru() {
            while let Some((_, pending)) = keys.pop_lru() {
                taken.push(pending);
            }
        }
        taken
    }

    pub fn clear(&mut self) {
        self.by_sender.clear();
    }

    /// Holds `pending`, returning whether another key was evicted for it.
    ///
    /// A key for a member and index already held replaces it if it is at least
    /// as recent, and is dropped otherwise.
    pub fn insert(&mut self, pending: PendingInboundKey) -> bool {
        let sender = pending.key.sender.clone();
        let slot = (pending.key.member_id.clone(), pending.key.key_index);
        let evicts_sender =
            !self.by_sender.contains(&sender) && self.by_sender.len() == PENDING_KEY_SENDERS;
        let keys = self
            .by_sender
            .get_or_insert_mut(sender, || LruCache::new(capacity(PENDING_KEYS_PER_SENDER)));
        if keys
            .peek(&slot)
            .is_some_and(|held| held.key.creation_ts > pending.key.creation_ts)
        {
            return false;
        }
        let evicts_key = keys
            .push(slot.clone(), pending)
            .is_some_and(|(evicted, _)| evicted != slot);
        evicts_sender || evicts_key
    }
}

/// An inbound encryption key received from another participant.
///
/// These keys are used to decrypt media streams from other participants.
/// They are received via to-device messages of type `m.rtc.encryption_key` (MSC4143).
#[derive(Clone, Debug)]
pub struct InboundEncryptionKey {
    /// Raw key bytes (32 bytes for AES-256)
    pub key: SecretSlice<u8>,
    /// Key index (0-255), used in S-Frame headers
    pub key_index: u8,
    /// The user that sent the key, as Olm decryption attributed it.
    pub sender: String,
    /// The `member_id` from the sender's `m.rtc.member` event
    pub member_id: String,
    /// Timestamp (ms) when this key was created by the sender
    pub creation_ts: u64,
}

impl InboundEncryptionKey {
    /// The member event this key belongs to.
    pub fn member(&self) -> MemberRef {
        MemberRef::new(&self.sender, &self.member_id)
    }
}

/// An outbound encryption key for encrypting our own media.
///
/// This key is distributed to other participants via to-device messages
/// and used to encrypt media streams we send to the transport layer.
#[derive(Clone, Debug)]
pub struct OutboundEncryptionKey {
    /// Raw key bytes (32 bytes for AES-256)
    pub key: SecretSlice<u8>,
    /// Key index (0-255)
    pub key_index: u8,
    /// Timestamp (ms) when this key was created
    pub creation_ts: u64,
    /// List of participants this key has been shared with
    pub shared_with: Vec<ParticipantDeviceInfo>,
}

/// Signal sent to the application when new key material is available.
///
/// The application layer uses these raw bytes with key derivation/stretching
/// to produce the actual encryption keys needed for media encryption/decryption.
#[derive(Clone, Debug)]
pub struct KeyMaterialSignal {
    /// Raw key bytes
    pub key: SecretSlice<u8>,
    /// Key index
    pub key_index: u8,
    /// RTC backend identity string for this participant
    /// Used by the media layer to identify the key source
    pub rtc_backend_identity: String,
    /// How long the consumer must wait before *using* this key to encrypt,
    /// in milliseconds (MSC4143 `delayBeforeUse`). `0` means usable at once.
    ///
    /// Non-zero only for our own rotated outbound key: peers need time to
    /// receive it before we start encrypting with it. Inbound keys and the very
    /// first outbound key are always `0` — an inbound key is only ever used to
    /// *decrypt*, where waiting would just drop frames.
    ///
    /// Honouring this is the consumer's job, and it must not do so by blocking:
    /// the core signals on its caller's task, which for the FFI is a
    /// synchronous host call. Schedule the activation and return.
    pub use_after_ms: u64,
}

/// Configuration for the encryption manager.
///
/// These parameters control key rotation behavior as specified in MSC4143.
#[derive(Clone, Debug)]
pub struct EncryptionConfig {
    /// Time to wait (ms) before using a newly distributed key (MSC4143: delayBeforeUse).
    ///
    /// This ensures the key has time to be delivered to all participants before
    /// it is used for encryption. Default: 5000ms (5 seconds).
    pub delay_before_use_ms: u64,

    /// How long a key counts as **fresh** (MSC4143: keyRotationGracePeriod).
    /// Default: 10000ms (10 seconds).
    ///
    /// While fresh, a key is handed to arriving members rather than replaced —
    /// which is what keeps a bulk join from costing a rotation per arrival — and a
    /// departure inside the window is answered by a single rotation at its end
    /// rather than one each.
    ///
    /// The two costs it trades against each other: an arrival can read up to this
    /// much of the call from before they joined, and a member who leaves stays
    /// readable for up to this much plus `delay_before_use_ms`. Against that, it is
    /// what bounds key traffic in a call whose joined memberships keep changing, to one rotation
    /// per period.
    ///
    /// Values below `delay_before_use_ms` have no effect: a key that has not come
    /// into use yet is certainly fresh.
    pub key_rotation_grace_period_ms: u64,

    /// Longest a key may be used before it is replaced regardless of membership.
    /// Default: 5_400_000ms (1h30).
    ///
    /// Without a cap, one key protects a whole call: a 25-hour meeting encrypts 25
    /// hours of media under a single key, and anything that recovers it recovers all
    /// of them. Expiring keys bounds that to this interval.
    ///
    /// What it protects against is a key extracted at a point in time — a memory
    /// dump, a leaked log, a key pulled off a device that has since been secured —
    /// against ciphertext a colluding SFU recorded. It does *not* help against a
    /// device that stays compromised: that device is sent every later key too.
    ///
    /// Cheap: a settled call spends one rotation per period, so `n * (n - 1)`
    /// to-device messages every 1h30.
    ///
    /// Must exceed `key_rotation_grace_period_ms` to mean anything; a shorter value
    /// is raised to it.
    pub max_key_lifetime_ms: u64,

    /// Whether to manage media keys (default: true).
    ///
    /// If false, the encryption manager will not distribute keys or signal
    /// key material to the application. This is useful for testing or for
    /// sessions that don't require encryption.
    pub manage_media_keys: bool,

    /// Whether to discard keys from senders the client does not confirm
    /// (default: true).
    ///
    /// MSC4143 defers to [MSC4153] here: clients that exclude insecure devices
    /// elsewhere SHOULD also exclude them as key sources. Turn this off only
    /// where unverified devices are expected, such as throwaway test logins.
    ///
    /// [MSC4153]: https://github.com/matrix-org/matrix-spec-proposals/pull/4153
    pub require_confirmed_sender: bool,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            delay_before_use_ms: 5000,            // MSC4143 default
            key_rotation_grace_period_ms: 10_000, // MSC4143 default
            max_key_lifetime_ms: 90 * 60 * 1000,  // 1h30
            manage_media_keys: true,
            require_confirmed_sender: true,
        }
    }
}

/// Filter for detecting outdated keys.
///
/// This handles the case where keys might arrive out of order, e.g., after a
/// quick join/leave/join, there might be multiple keys at the same index but
/// with different timestamps. The filter keeps only the latest key at each
/// index for each participant.
///
/// From MSC4143: "It is possible that keys arrive in the wrong order. For example,
/// after a quick join/leave/join, there will be 2 keys of index 0 distributed, and
/// if they are received in the wrong order, the stream won't be decryptable."
///
/// # What this can actually detect
///
/// MSC4143 puts no creation timestamp on the wire, so the only timestamp
/// available is the moment *we* received the key. Receive order is therefore the
/// whole of our ordering information, and "the latest key" can only mean "the
/// last one received" — this filter cannot recognise a genuinely stale key that
/// merely arrived late, which is the case the MSC is describing. It is kept
/// because it is the right shape for the day a sender timestamp exists, and
/// because it still bounds one real case: two deliveries stamped identically.
///
/// Deduplicating *identical* re-deliveries is a separate job, done on the key
/// material itself where a re-send of the same key is recognisable without any
/// timestamp at all.
#[derive(Clone, Debug)]
pub struct OutdatedKeyFilter {
    /// The latest timestamp seen per member event and key index.
    pub buffer: HashMap<(MemberRef, u8), u64>,
    /// Buffer TTL in milliseconds - entries older than this will be cleaned up
    pub buffer_ttl_ms: u64,
}

impl Default for OutdatedKeyFilter {
    fn default() -> Self {
        Self {
            buffer: HashMap::new(),
            buffer_ttl_ms: 5000, // 5 seconds
        }
    }
}

impl OutdatedKeyFilter {
    /// Creates a new OutdatedKeyFilter with the specified TTL.
    pub fn with_ttl(ttl_ms: u64) -> Self {
        Self {
            buffer: HashMap::new(),
            buffer_ttl_ms: ttl_ms,
        }
    }

    /// Checks if a candidate key is outdated.
    ///
    /// Returns `true` if the key should be dropped (outdated), `false` otherwise.
    ///
    /// # Arguments
    /// * `member` - The member event the key belongs to
    /// * `key_index` - The key index
    /// * `candidate_ts` - The timestamp of the candidate key
    ///
    /// # Logic
    /// If we already have a key from this member at the same index with a
    /// timestamp strictly newer than the candidate's, the candidate is outdated
    /// and should be dropped.
    ///
    /// Equal timestamps let the candidate through, deliberately. Timestamps are
    /// stamped on receipt (see the type docs), so two keys at one index in the
    /// same millisecond are a rekey we saw twice in quick succession, not
    /// evidence of staleness — and the later one is the one the sender is now
    /// encrypting with. Treating equal as outdated silently discarded it and left
    /// the stream undecryptable, which is the failure this filter exists to
    /// prevent.
    pub fn is_outdated(&self, member: &MemberRef, key_index: u8, candidate_ts: u64) -> bool {
        if let Some(&existing_ts) = self.buffer.get(&(member.clone(), key_index)) {
            // Only a strictly newer key already in hand makes this one outdated.
            if existing_ts > candidate_ts {
                return true;
            }
        }
        false
    }

    /// Adds a key to the filter and returns whether it was outdated.
    ///
    /// If the key is not outdated, it's added to the buffer.
    /// Returns `true` if the key was outdated (and should be dropped).
    pub fn check_and_add(&mut self, member: &MemberRef, key_index: u8, candidate_ts: u64) -> bool {
        let outdated = self.is_outdated(member, key_index, candidate_ts);
        if !outdated {
            self.buffer
                .insert((member.clone(), key_index), candidate_ts);
        }
        outdated
    }

    /// Cleans up old entries from the buffer.
    ///
    /// Removes entries whose timestamp is older than `current_ts - buffer_ttl_ms`.
    pub fn cleanup(&mut self, current_ts: u64) {
        self.buffer
            .retain(|_, ts| current_ts.saturating_sub(*ts) < self.buffer_ttl_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_participant_device_info_map_key() {
        let info = ParticipantDeviceInfo {
            user_id: "@alice:example.org".to_string(),
            device_id: "device123".to_string(),
            member_id: "xyzABCDEF0123".to_string(),
            membership_ts: None,
        };

        assert_eq!(info.map_key(), "xyzABCDEF0123");
    }

    #[test]
    fn test_encryption_config_default() {
        let config = EncryptionConfig::default();

        assert_eq!(config.delay_before_use_ms, 5000);
        assert_eq!(config.key_rotation_grace_period_ms, 10_000);
        assert!(config.manage_media_keys);
    }

    #[test]
    fn test_outdated_key_filter_not_outdated() {
        let filter = OutdatedKeyFilter::default();

        let member = MemberRef::new("@alice:example.org", "alice-uuid");

        // First key at index 0 with timestamp 1000 - should not be outdated
        assert!(!filter.is_outdated(&member, 0, 1000));
    }

    #[test]
    fn test_outdated_key_filter_same_index_newer_timestamp() {
        let mut filter = OutdatedKeyFilter::default();

        let member = MemberRef::new("@alice:example.org", "alice-uuid");

        // Add key at index 0 with timestamp 1000
        filter.buffer.insert((member.clone(), 0), 1000);

        // New key at same index with newer timestamp 2000 - should not be outdated
        assert!(!filter.is_outdated(&member, 0, 2000));

        // New key at same index with older timestamp 500 - should be outdated
        assert!(filter.is_outdated(&member, 0, 500));
    }

    #[test]
    fn test_outdated_key_filter_different_index() {
        let mut filter = OutdatedKeyFilter::default();

        let member = MemberRef::new("@alice:example.org", "alice-uuid");

        // Add key at index 0 with timestamp 1000
        filter.buffer.insert((member.clone(), 0), 1000);

        // Key at index 1 should not be outdated regardless of timestamp
        assert!(!filter.is_outdated(&member, 1, 500));
        assert!(!filter.is_outdated(&member, 1, 2000));
    }

    #[test]
    fn test_outdated_key_filter_check_and_add() {
        let mut filter = OutdatedKeyFilter::default();

        let member = MemberRef::new("@alice:example.org", "alice-uuid");

        // First key at index 0 with ts=1000 - not outdated, should be added
        assert!(!filter.check_and_add(&member, 0, 1000));
        assert!(filter.buffer.contains_key(&(member.clone(), 0)));

        // Second key at index 0 with ts=500 - outdated, should NOT be added
        assert!(filter.check_and_add(&member, 0, 500));
        // Buffer should still have the first key
        assert_eq!(filter.buffer.get(&(member.clone(), 0)), Some(&1000));

        // Third key at index 0 with ts=2000 - not outdated, should replace
        assert!(!filter.check_and_add(&member, 0, 2000));
        assert_eq!(filter.buffer.get(&(member.clone(), 0)), Some(&2000));
    }

    #[test]
    fn test_outdated_key_filter_cleanup() {
        let mut filter = OutdatedKeyFilter::with_ttl(1000); // 1 second TTL
        let member = MemberRef::new("@alice:example.org", "alice-uuid");

        // Add old key
        filter.buffer.insert((member.clone(), 0), 1000);

        // Cleanup at ts=3000 - should remove key older than 1000ms
        filter.cleanup(3000);
        assert!(filter.buffer.is_empty());

        // Add recent key
        filter.buffer.insert((member.clone(), 0), 2500);

        // Cleanup at ts=3000 - should keep key (only 500ms old)
        filter.cleanup(3000);
        assert!(!filter.buffer.is_empty());
    }

    fn pending(sender: &str, member_id: &str, key_index: u8, at: u64) -> PendingInboundKey {
        PendingInboundKey {
            key: InboundEncryptionKey {
                key: vec![key_index; 32].into(),
                key_index,
                sender: sender.to_owned(),
                member_id: member_id.to_owned(),
                creation_ts: at,
            },
            origin: KeyOrigin::Encrypted {
                sender_user_id: sender.to_owned(),
                sender_device_id: Some("DEVICE".to_owned()),
                sender_is_confirmed: true,
            },
        }
    }

    fn members(keys: &mut PendingKeys) -> Vec<(String, String)> {
        keys.take()
            .into_iter()
            .map(|held| (held.key.sender, held.key.member_id))
            .collect()
    }

    #[test]
    fn one_sender_flooding_pending_keys_evicts_only_its_own() {
        let mut keys = PendingKeys::default();
        keys.insert(pending("@bob:x", "bob", 0, 0));
        for n in 0..PENDING_KEYS_PER_SENDER as u64 * 4 {
            keys.insert(pending("@mallory:x", &format!("m{n}"), 0, 1 + n));
        }

        let held = members(&mut keys);
        assert_eq!(held.len(), PENDING_KEYS_PER_SENDER + 1);
        assert!(held.contains(&("@bob:x".to_owned(), "bob".to_owned())));
        let newest = format!("m{}", PENDING_KEYS_PER_SENDER as u64 * 4 - 1);
        assert!(
            held.contains(&("@mallory:x".to_owned(), newest)),
            "the sender's oldest go first"
        );
    }

    #[test]
    fn the_least_recent_sender_goes_when_the_table_is_full() {
        let mut keys = PendingKeys::default();
        for n in 0..PENDING_KEY_SENDERS as u64 + 1 {
            assert_eq!(
                keys.insert(pending(&format!("@u{n}:x"), "id", 0, n)),
                n == PENDING_KEY_SENDERS as u64,
            );
        }

        let held = members(&mut keys);
        assert_eq!(held.len(), PENDING_KEY_SENDERS);
        assert!(!held.contains(&("@u0:x".to_owned(), "id".to_owned())));
    }

    #[test]
    fn a_pending_key_for_the_same_member_and_index_is_replaced_only_by_a_newer_one() {
        let mut keys = PendingKeys::default();
        keys.insert(pending("@bob:x", "bob", 0, 10));
        assert!(!keys.insert(pending("@bob:x", "bob", 0, 5)));
        keys.insert(pending("@bob:x", "bob", 1, 10));

        let mut held = keys.take();
        assert_eq!(held.len(), 2, "one per member and index");
        held.sort_by_key(|held| held.key.key_index);
        assert_eq!(
            held[0].key.creation_ts, 10,
            "the older key did not replace it"
        );
    }
}
