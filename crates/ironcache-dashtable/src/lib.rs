// SPDX-License-Identifier: MIT OR Apache-2.0
//! Dash-style extendible hashing (#285, DASHTABLE.md): [`index::DashIndex`], in which each shard's store finds its keys.

pub mod index;
mod parts;
