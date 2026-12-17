//! Flow management for neper-style workloads.
//!
//! A "flow" is a single TCP connection managed by a thread's mio event loop.
//! This module provides the generic [`Flow`] struct, token-indexed storage
//! ([`FlowMap`]), and the [`Action`] enum that event handlers return to
//! drive flow lifecycle.

use std::io;

use mio::net::TcpStream;
use mio::{Interest, Registry, Token};

/// A network flow (TCP connection) managed by a thread's event loop.
pub(crate) struct Flow<S> {
    pub(crate) stream: TcpStream,
    pub(crate) token: Token,
    pub(crate) state: S,
    /// Remaining bytes for the current I/O operation.
    pub(crate) xfer: usize,
}

/// What the event loop should do after processing a flow event.
#[derive(Clone, Copy)]
pub(crate) enum Action {
    /// No change to mio registration.
    Continue,
    /// Reregister the flow with a new interest set.
    Reregister(Interest),
    /// Deregister and remove the flow.
    Remove,
}

pub(crate) type FlowMap<S> = Slots<Flow<S>>;

const INDEX_BITS: u32 = usize::BITS / 2;
const INDEX_MASK: usize = (1 << INDEX_BITS) - 1;
const GENERATION_STEP: usize = 1 << INDEX_BITS;

struct Slot<T> {
    token: Token,
    value: Option<T>,
}

pub(crate) struct Slots<T> {
    slots: Vec<Slot<T>>,
    free: Vec<usize>,
}

pub(crate) struct VacantEntry<'a, T> {
    slot: &'a mut Slot<T>,
    free: &'a mut Vec<usize>,
}

/// Errors produced by [`FlowMap`] and [`apply_action`].
#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("flow map cannot grow past {slots} slots")]
    Exhausted { slots: usize },
    /// The poll registry rejected an operation on a live flow.
    #[error("failed to {operation} flow token {token}: {source}")]
    Registry {
        /// The registry operation that failed.
        operation: &'static str,
        /// Token of the flow.
        token: usize,
        /// Underlying IO error.
        #[source]
        source: io::Error,
    },
}

fn index(token: Token) -> Option<usize> {
    (token.0 & INDEX_MASK).checked_sub(1)
}

impl<T> Slots<T> {
    pub(crate) fn new(flows: usize) -> Self {
        let capacity = flows.saturating_mul(2);
        Self {
            slots: Vec::with_capacity(capacity),
            free: Vec::with_capacity(capacity),
        }
    }

    pub(crate) fn vacant_entry(&mut self) -> Result<VacantEntry<'_, T>, Error> {
        if self.free.is_empty() {
            let idx = self.slots.len();
            if idx >= INDEX_MASK {
                return Err(Error::Exhausted { slots: idx });
            }
            self.slots.push(Slot {
                token: Token(idx + 1),
                value: None,
            });
            self.free.push(idx);
        }
        let Self { slots, free } = self;
        let len = slots.len();
        match free.last().and_then(|&idx| slots.get_mut(idx)) {
            Some(slot) => Ok(VacantEntry { slot, free }),
            None => Err(Error::Exhausted { slots: len }),
        }
    }

    pub(crate) fn get_mut(&mut self, token: Token) -> Option<&mut T> {
        let slot = self.slots.get_mut(index(token)?)?;
        if slot.token != token {
            return None;
        }
        slot.value.as_mut()
    }

    pub(crate) fn remove(&mut self, token: Token) -> Option<T> {
        let idx = index(token)?;
        let slot = self.slots.get_mut(idx)?;
        if slot.token != token {
            return None;
        }
        let value = slot.value.take()?;
        slot.token = Token(token.0.wrapping_add(GENERATION_STEP));
        self.free.push(idx);
        Some(value)
    }
}

impl<'a, T> VacantEntry<'a, T> {
    pub(crate) fn token(&self) -> Token {
        self.slot.token
    }

    pub(crate) fn insert(self, value: T) -> &'a mut T {
        self.free.pop();
        self.slot.value.insert(value)
    }
}

/// Apply an [`Action`] to a flow via the poll registry.
///
/// # Errors
///
/// Returns [`Error::Registry`] if the registry rejects the reregister or
/// deregister. A live, owned flow should always accept both operations, so a
/// failure means the thread's event loop can no longer be driven correctly and
/// the caller is expected to treat it as fatal for that thread.
pub(crate) fn apply_action<S>(
    action: Action,
    token: Token,
    flows: &mut FlowMap<S>,
    registry: &Registry,
) -> Result<(), Error> {
    match action {
        Action::Continue => {}
        Action::Reregister(interest) => {
            if let Some(flow) = flows.get_mut(token) {
                registry
                    .reregister(&mut flow.stream, flow.token, interest)
                    .map_err(|source| Error::Registry {
                        operation: "reregister",
                        token: token.0,
                        source,
                    })?;
            }
        }
        Action::Remove => {
            if let Some(mut flow) = flows.remove(token) {
                registry
                    .deregister(&mut flow.stream)
                    .map_err(|source| Error::Registry {
                        operation: "deregister",
                        token: token.0,
                        source,
                    })?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Slots;
    use mio::Token;
    use proptest::prelude::*;

    #[derive(Debug, Clone)]
    enum Op {
        Insert,
        InsertAbandoned,
        Remove(usize),
        RemoveStale(usize),
        Get(usize),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => Just(Op::Insert),
            1 => Just(Op::InsertAbandoned),
            3 => any::<usize>().prop_map(Op::Remove),
            1 => any::<usize>().prop_map(Op::RemoveStale),
            2 => any::<usize>().prop_map(Op::Get),
        ]
    }

    proptest! {
        #[test]
        fn matches_model(flows in 0usize..8, ops in prop::collection::vec(op(), 0..256)) {
            let mut slots: Slots<u32> = Slots::new(flows);
            let mut live: Vec<(Token, u32)> = Vec::new();
            let mut retired: Vec<Token> = Vec::new();
            let mut issued: Vec<Token> = Vec::new();
            let mut peak = 0usize;
            let mut next_value = 0u32;

            for op in ops {
                match op {
                    Op::Insert => {
                        let entry = slots.vacant_entry().unwrap();
                        let token = entry.token();
                        prop_assert_ne!(token, Token(0));
                        prop_assert!(!issued.contains(&token));
                        issued.push(token);
                        let value = next_value;
                        next_value += 1;
                        prop_assert_eq!(*entry.insert(value), value);
                        live.push((token, value));
                    }
                    Op::InsertAbandoned => {
                        let token = slots.vacant_entry().unwrap().token();
                        prop_assert!(slots.get_mut(token).is_none());
                    }
                    Op::Remove(i) => {
                        if live.is_empty() {
                            continue;
                        }
                        let (token, value) = live.swap_remove(i % live.len());
                        prop_assert_eq!(slots.remove(token), Some(value));
                        prop_assert!(slots.get_mut(token).is_none());
                        retired.push(token);
                    }
                    Op::RemoveStale(i) => {
                        if retired.is_empty() {
                            continue;
                        }
                        let token = retired[i % retired.len()];
                        prop_assert!(slots.remove(token).is_none());
                        prop_assert!(slots.get_mut(token).is_none());
                    }
                    Op::Get(i) => {
                        if live.is_empty() {
                            continue;
                        }
                        let (token, value) = live[i % live.len()];
                        prop_assert_eq!(slots.get_mut(token).copied(), Some(value));
                    }
                }
                peak = peak.max(live.len());
                prop_assert!(slots.slots.len() <= peak + 1);
                prop_assert_eq!(slots.slots.len() - slots.free.len(), live.len());
                for (token, value) in &live {
                    prop_assert_eq!(slots.get_mut(*token).copied(), Some(*value));
                }
            }
        }
    }
}
