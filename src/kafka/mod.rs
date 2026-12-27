// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The Kafka admin layer: metadata, leader routing, offsets, groups, configs, ACLs. Connections,
//! SASL, TLS and record encoding come from the vayumq-client crate; this module is the interim
//! copy of the broker's console admin code that moves into vayumq-client phase 2 (then only the
//! `use crate::kafka::...` paths change).

pub mod access;
mod cluster;
mod groups;
pub mod moves;
pub mod ops;
pub mod plan;

pub use cluster::{Cluster, Meta};
pub use vayumq_client::scram::Mechanism;
pub use vayumq_client::{Headers, Security, encode_records, now_ms};

/// `n` random bytes as hex (session tokens).
pub fn random_hex(n: usize) -> String {
    vayumq_client::scram::random(n)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
