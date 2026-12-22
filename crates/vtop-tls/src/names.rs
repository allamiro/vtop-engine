//! What a handshake negotiated, as bounded metric labels.
//!
//! A label value is never the raw code point a peer sent: a peer chooses
//! that, and an unbounded label grows the time-series database without
//! limit. Every value here is one of a fixed set, and anything else is
//! `other`.

use rustls::{NamedGroup, ProtocolVersion};

/// A key-exchange group, as the `group` label on `vtop_tls_*` metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupName {
    /// Hybrid ML-KEM-768 with X25519 (`X25519MLKEM768`, 0x11ec).
    X25519Mlkem768,
    /// Hybrid ML-KEM-768 with P-256 (`SecP256r1MLKEM768`, 0x11eb).
    Secp256r1Mlkem768,
    /// Hybrid ML-KEM-1024 with P-384 (`SecP384r1MLKEM1024`, 0x11ed),
    /// which aws-lc-rs supports from rustls 0.23.49.
    Secp384r1Mlkem1024,
    /// ML-KEM-768 alone (0x0201).
    Mlkem768,
    /// ML-KEM-1024 alone (0x0202).
    Mlkem1024,
    X25519,
    Secp256r1,
    Secp384r1,
    /// Any other group, including one a peer invented.
    Other,
}

impl GroupName {
    /// Every value, in label order.
    pub const ALL: [GroupName; 9] = [
        GroupName::X25519Mlkem768,
        GroupName::Secp256r1Mlkem768,
        GroupName::Secp384r1Mlkem1024,
        GroupName::Mlkem768,
        GroupName::Mlkem1024,
        GroupName::X25519,
        GroupName::Secp256r1,
        GroupName::Secp384r1,
        GroupName::Other,
    ];

    /// The label value.
    pub fn as_label(self) -> &'static str {
        match self {
            GroupName::X25519Mlkem768 => "x25519mlkem768",
            GroupName::Secp256r1Mlkem768 => "secp256r1mlkem768",
            GroupName::Secp384r1Mlkem1024 => "secp384r1mlkem1024",
            GroupName::Mlkem768 => "mlkem768",
            GroupName::Mlkem1024 => "mlkem1024",
            GroupName::X25519 => "x25519",
            GroupName::Secp256r1 => "secp256r1",
            GroupName::Secp384r1 => "secp384r1",
            GroupName::Other => "other",
        }
    }

    /// Whether the group includes ML-KEM, alone or in a hybrid. `Other` is
    /// not counted, even if a peer's unknown group happens to be one: an
    /// unknown group is not evidence of anything.
    pub fn is_post_quantum(self) -> bool {
        matches!(
            self,
            GroupName::X25519Mlkem768
                | GroupName::Secp256r1Mlkem768
                | GroupName::Secp384r1Mlkem1024
                | GroupName::Mlkem768
                | GroupName::Mlkem1024
        )
    }
}

impl From<NamedGroup> for GroupName {
    fn from(group: NamedGroup) -> Self {
        match group {
            NamedGroup::X25519MLKEM768 => GroupName::X25519Mlkem768,
            NamedGroup::secp256r1MLKEM768 => GroupName::Secp256r1Mlkem768,
            NamedGroup::secp384r1MLKEM1024 => GroupName::Secp384r1Mlkem1024,
            NamedGroup::MLKEM768 => GroupName::Mlkem768,
            NamedGroup::MLKEM1024 => GroupName::Mlkem1024,
            NamedGroup::X25519 => GroupName::X25519,
            NamedGroup::secp256r1 => GroupName::Secp256r1,
            NamedGroup::secp384r1 => GroupName::Secp384r1,
            _ => GroupName::Other,
        }
    }
}

/// A TLS protocol version, as the `tls_version` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TlsVersion {
    Tls12,
    Tls13,
    /// Anything else, which a VTOP client never negotiates.
    Other,
}

impl TlsVersion {
    /// Every value, in label order.
    pub const ALL: [TlsVersion; 3] = [TlsVersion::Tls12, TlsVersion::Tls13, TlsVersion::Other];

    /// The label value.
    pub fn as_label(self) -> &'static str {
        match self {
            TlsVersion::Tls12 => "tls12",
            TlsVersion::Tls13 => "tls13",
            TlsVersion::Other => "other",
        }
    }
}

impl From<ProtocolVersion> for TlsVersion {
    fn from(version: ProtocolVersion) -> Self {
        match version {
            ProtocolVersion::TLSv1_2 => TlsVersion::Tls12,
            ProtocolVersion::TLSv1_3 => TlsVersion::Tls13,
            _ => TlsVersion::Other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// Every group rustls's aws-lc-rs backend can negotiate, offered by
    /// default or not, has a label of its own and is classified correctly.
    #[test]
    fn every_group_the_aws_lc_rs_backend_supports_is_named() {
        for group in rustls::crypto::aws_lc_rs::ALL_KX_GROUPS {
            let name = GroupName::from(group.name());
            assert_ne!(name, GroupName::Other, "{:?} has no label", group.name());
            let hybrid_or_pure = matches!(
                group.name(),
                NamedGroup::X25519MLKEM768
                    | NamedGroup::secp256r1MLKEM768
                    | NamedGroup::secp384r1MLKEM1024
                    | NamedGroup::MLKEM768
                    | NamedGroup::MLKEM1024
            );
            assert_eq!(
                name.is_post_quantum(),
                hybrid_or_pure,
                "{:?} is labelled {} with is_post_quantum = {}",
                group.name(),
                name.as_label(),
                name.is_post_quantum()
            );
        }
    }

    /// A group VTOP does not offer, and a code point a peer made up, are
    /// `other`, never their own label value.
    #[test]
    fn unknown_and_unoffered_groups_are_other() {
        for group in [
            NamedGroup::secp521r1,
            NamedGroup::X448,
            NamedGroup::FFDHE2048,
            NamedGroup::MLKEM512,
            NamedGroup::from(0x11ed),
            NamedGroup::from(0xfafa),
        ] {
            assert_eq!(GroupName::from(group), GroupName::Other, "{group:?}");
        }
        assert!(!GroupName::Other.is_post_quantum());
    }

    #[test]
    fn labels_are_distinct_lowercase_and_listed_once() {
        let groups: BTreeSet<_> = GroupName::ALL.iter().map(|g| g.as_label()).collect();
        assert_eq!(groups.len(), GroupName::ALL.len());
        let versions: BTreeSet<_> = TlsVersion::ALL.iter().map(|v| v.as_label()).collect();
        assert_eq!(versions.len(), TlsVersion::ALL.len());
        for label in groups.iter().chain(versions.iter()) {
            assert!(
                label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()),
                "{label}"
            );
        }
    }

    #[test]
    fn versions_map_to_their_labels() {
        assert_eq!(
            TlsVersion::from(ProtocolVersion::TLSv1_3),
            TlsVersion::Tls13
        );
        assert_eq!(
            TlsVersion::from(ProtocolVersion::TLSv1_2),
            TlsVersion::Tls12
        );
        assert_eq!(
            TlsVersion::from(ProtocolVersion::TLSv1_1),
            TlsVersion::Other
        );
        assert_eq!(
            TlsVersion::from(ProtocolVersion::from(0x7f1c)),
            TlsVersion::Other
        );
    }
}
