// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! TEMPORARY (spec 049): the move from the standalone JWT service's
//! `/sfu/get` to the homeserver's CS API `get_token`.
//!
//! While a homeserver announces a LiveKit transport with both `url` and
//! `livekit_service_url`, a member publishing it may have taken its token from
//! either flow, depending on its client version, so it may hold either
//! identity. Which flow we take ourselves is chosen per call ([`FlowChoice`]).
//! Everything that exists only for that is here, so that it goes away in one
//! piece once homeservers stop announcing `livekit_service_url`.

use std::collections::HashSet;
use std::sync::Mutex;

use matrix_rtc_core::{IdentitySubject, LiveKitFlows, LiveKitTransport, RtcIdentity};

use super::{LiveKitTarget, identity};

/// The identities a member may hold when its published transport names both
/// flows: [`RtcIdentity::Transition`]. `None` for a transport naming one flow.
/// When the device cannot be attributed, the `/sfu/get` identity is unknown and
/// only the hashed one is left.
pub fn identity_for_both(
    transport: &LiveKitTransport,
    subject: &IdentitySubject<'_>,
) -> Option<RtcIdentity> {
    transport.url()?;
    transport.livekit_service_url()?;
    let hashed = identity::msc4195_identity(subject.user_id, subject.member_id);
    let Some(device_id) = subject.device_id else {
        return Some(RtcIdentity::Single(hashed));
    };
    Some(RtcIdentity::Transition {
        hashed,
        legacy: identity::legacy_identity(subject.user_id, device_id),
    })
}

/// Which flow each of a call's LiveKit connections takes, for transports
/// naming both (R7, R8, R13, R14). One per call, shared by the transport's
/// connection keys, settled from the join's [`LiveKitFlows`].
#[derive(Debug, Default)]
pub struct FlowChoice {
    flows: LiveKitFlows,
    /// Servers whose `get_token` failed us: their SFUs are subscribed through
    /// `/sfu/get` for the rest of the call (R13).
    get_token_failed: Mutex<HashSet<String>>,
}

impl FlowChoice {
    pub fn new(flows: LiveKitFlows) -> Self {
        Self {
            flows,
            ..Self::default()
        }
    }

    /// The target we publish on `transport` through: `get_token` when the
    /// join allowed it (R8), `/sfu/get` otherwise (R7).
    pub fn own_target(&self, transport: &LiveKitTransport, own_user_id: &str) -> LiveKitTarget {
        match transport.url() {
            Some(url) if names_both(transport) && self.flows.get_token => LiveKitTarget::CsApi {
                url: url.to_owned(),
                server_name: transport.sfu_server_name(own_user_id).to_owned(),
            },
            _ => LiveKitTarget::for_transport(transport, own_user_id),
        }
    }

    /// The target we subscribe to `publisher_user_id`'s `transport` through:
    /// `get_token` when the join settled on it and the SFU's server has not
    /// failed us (R13), else the flow the transport's shape selects.
    ///
    /// A transport whose `url` is our own SFU's gets its own target, and so
    /// its own token, like any other (067 R17): whether it leads to our
    /// connection is the token's to say, never the address's (067 R11). Our
    /// media still goes out only on our own handle (R14).
    pub fn subscribe_target(
        &self,
        transport: &LiveKitTransport,
        publisher_user_id: &str,
    ) -> LiveKitTarget {
        if let Some(url) = transport.url()
            && names_both(transport)
            && self.flows.get_token
        {
            let server_name = transport.sfu_server_name(publisher_user_id);
            let failed = self.get_token_failed.lock().expect("flow choice poisoned");
            if !failed.contains(server_name) {
                return LiveKitTarget::CsApi {
                    url: url.to_owned(),
                    server_name: server_name.to_owned(),
                };
            }
        }
        LiveKitTarget::for_transport(transport, publisher_user_id)
    }

    /// A subscription on `connection_key` failed to connect. When it went
    /// through `get_token`, its server is subscribed through `/sfu/get` from
    /// now on, and `true` says its members may now map to another
    /// connection. The SFU's own failures count too: `/sfu/get` reaches the
    /// SFU through the peer's JWT service, and may get in where we did not.
    pub fn subscription_failed(&self, connection_key: &str) -> bool {
        let Some(LiveKitTarget::CsApi { server_name, .. }) =
            LiveKitTarget::from_connection_key(connection_key)
        else {
            return false;
        };
        let newly = self
            .get_token_failed
            .lock()
            .expect("flow choice poisoned")
            .insert(server_name.clone());
        if newly {
            log::warn!(
                "get_token for {server_name}'s SFU failed; subscribing to it through /sfu/get"
            );
        }
        newly
    }
}

fn names_both(transport: &LiveKitTransport) -> bool {
    transport.url().is_some() && transport.livekit_service_url().is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: &str = "@me:a.org";
    const PEER: &str = "@peer:b.org";

    fn both(url: &str, service: &str) -> LiveKitTransport {
        LiveKitTransport::new(Some(url.into()), Some(service.into()), None).unwrap()
    }

    fn sfu_get(service: &str) -> LiveKitTarget {
        LiveKitTarget::SfuGet {
            service_url: service.into(),
        }
    }

    fn cs_api(url: &str, server_name: &str) -> LiveKitTarget {
        LiveKitTarget::CsApi {
            url: url.into(),
            server_name: server_name.into(),
        }
    }

    fn choice(get_token: bool) -> FlowChoice {
        FlowChoice::new(LiveKitFlows { get_token })
    }

    #[test]
    fn by_default_both_fields_stay_on_sfu_get() {
        let flows = FlowChoice::default();
        let peer = both("wss://b", "https://jwt.b");
        assert_eq!(
            flows.own_target(&both("wss://a", "https://jwt.a"), ME),
            sfu_get("https://jwt.a")
        );
        assert_eq!(
            flows.subscribe_target(&peer, PEER),
            sfu_get("https://jwt.b")
        );
    }

    #[test]
    fn we_publish_through_get_token_only_when_allowed() {
        let ours = both("wss://a", "https://jwt.a");
        assert_eq!(
            choice(false).own_target(&ours, ME),
            sfu_get("https://jwt.a")
        );
        assert_eq!(
            choice(true).own_target(&ours, ME),
            cs_api("wss://a", "a.org")
        );
    }

    /// R13; and 067 R17: a peer transport on our own SFU's `url` gets its own
    /// target, so its own token, which alone says whether it is our
    /// connection.
    #[test]
    fn peers_are_subscribed_through_get_token_on_our_own_sfu_too() {
        let flows = choice(true);
        let own = flows.own_target(&both("wss://a", "https://jwt.a"), ME);
        assert_eq!(own, cs_api("wss://a", "a.org"));
        assert_eq!(
            flows.subscribe_target(&both("wss://b", "https://jwt.b"), PEER),
            cs_api("wss://b", "b.org")
        );
        assert_eq!(
            flows.subscribe_target(&both("wss://a", "https://jwt.a"), PEER),
            cs_api("wss://a", "b.org")
        );
        assert_eq!(
            flows.subscribe_target(&LiveKitTransport::sfu("wss://a"), PEER),
            cs_api("wss://a", "b.org")
        );
        // Publishing through `/sfu/get`, a peer naming only our SFU's `url`
        // is no longer keyed onto our connection by its address.
        let flows = choice(false);
        let own = flows.own_target(&both("wss://a", "https://jwt.a"), ME);
        assert_eq!(own, sfu_get("https://jwt.a"));
        assert_eq!(
            flows.subscribe_target(&LiveKitTransport::sfu("wss://a"), PEER),
            cs_api("wss://a", "b.org")
        );
    }

    #[test]
    fn a_server_whose_get_token_failed_is_subscribed_through_sfu_get() {
        let flows = choice(true);
        let peer = both("wss://b", "https://jwt.b");
        let failed = flows.subscribe_target(&peer, PEER).connection_key();
        assert!(flows.subscription_failed(&failed));
        assert!(!flows.subscription_failed(&failed));
        assert_eq!(
            flows.subscribe_target(&peer, PEER),
            sfu_get("https://jwt.b")
        );
        assert!(!flows.subscription_failed(&sfu_get("https://jwt.b").connection_key()));
    }

    #[test]
    fn a_transport_naming_one_flow_keeps_it() {
        let flows = choice(true);
        let service = LiveKitTransport::service("https://jwt.b");
        let sfu = LiveKitTransport::sfu("wss://b");
        assert_eq!(
            flows.subscribe_target(&service, PEER),
            sfu_get("https://jwt.b")
        );
        assert_eq!(
            flows.subscribe_target(&sfu, PEER),
            cs_api("wss://b", "b.org")
        );
        assert_eq!(flows.own_target(&service, ME), sfu_get("https://jwt.b"));
    }
}
