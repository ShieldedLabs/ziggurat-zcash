//! The heights of held nodes. A node says its height once, in its Version. After that the crawler
//! asks it for headers after a block it should know, and counts them.
//!
//! The held nodes supply the blocks to ask with. A block is used once `OPERATORS` operators have
//! shown it, so one node can't bend the chain that the others are measured by.

use std::collections::{HashMap, HashSet, VecDeque};

use ziggurat_zcash::protocol::payload::{block::Header, Hash};

use crate::chain::{reply_height, Chain, Height, Locator, TIP_MARGIN};

/// An operator's network, from `network::operator`.
type Operator = [u8; 16];

/// The operators that have to show a block, or vote on the offset.
const OPERATORS: usize = 3;
/// The latest blocks kept from one operator, more than a reply near the tip holds.
const SHOWN_KEPT: usize = 64;
/// Votes kept. The offset is a constant of the run, so more add nothing.
const MAX_VOTES: usize = 101;
/// The first block gets this number, and the others count from it until the offset is known.
const FIRST: u32 = 1 << 30;
/// The most headers in one reply, which is what a node sends that knows none of our blocks.
const FULL_REPLY: usize = 160;

#[derive(Default)]
pub struct Heights {
    chain: Chain,
    shown: HashMap<Operator, VecDeque<Hash>>,
    /// Each operator's real height minus our number for it.
    votes: HashMap<Operator, i64>,
    /// The operators whose replies built on our blocks. `OPERATORS` of them confirm the first
    /// block, since one node can forge a header on top of it.
    tips: HashSet<Operator>,
    /// The operators that replied `Behind` while the first block is unconfirmed. When `OPERATORS`
    /// have, and they outnumber `tips`, the block is likely off the chain, as after a reorg, and
    /// everything starts again. They stay here after a `Behind` reply lets them go.
    behind: HashSet<Operator>,
    /// Counts those restarts. A request asked before one can't be read after it.
    pub generation: u32,
}

/// What a reply says of a node's height.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// Our number for the node's tip, or for the highest it can be.
    Tip(u32),
    /// The node is behind by more than a reply, or on another chain. Only its next Version says
    /// where.
    Behind,
    /// Nothing to go on.
    Unclear,
}

fn links(headers: &[Header]) -> bool {
    headers.windows(2).all(|pair| {
        pair[0]
            .double_sha256()
            .is_ok_and(|hash| hash == pair[1].prev_block)
    })
}

impl Heights {
    /// `operator` showed us a block, in an announcement or a reply.
    pub fn shown(&mut self, operator: Operator, hash: Hash) {
        let blocks = self.shown.entry(operator).or_default();
        if !blocks.contains(&hash) {
            if blocks.len() == SHOWN_KEPT {
                blocks.pop_front();
            }
            blocks.push_back(hash);
        }
        if self.chain.locator().is_empty() && self.is_shown_by_enough(&hash) {
            self.chain.insert(FIRST, hash);
        }
    }

    fn is_shown_by_enough(&self, hash: &Hash) -> bool {
        let with = self.shown.values().filter(|blocks| blocks.contains(hash));
        with.take(OPERATORS).count() == OPERATORS
    }

    /// Forgets the blocks shown by operators that are no longer held.
    pub fn keep(&mut self, held: impl Fn(&Operator) -> bool) {
        self.shown.retain(|operator, _| held(operator));
    }

    /// The blocks to ask with, empty until the first is known.
    pub fn locator(&self) -> Locator {
        self.chain.locator()
    }

    /// Reads `operator`'s reply to `asked`. With `counts`, the reply also extends the chain.
    pub fn read(
        &mut self,
        operator: Operator,
        headers: &[Header],
        asked: &Locator,
        counts: bool,
    ) -> Reply {
        let reply = self.place(operator, headers, asked, counts);
        match reply {
            _ if !counts || self.tips.len() >= OPERATORS => {}
            Reply::Tip(_) => {
                self.tips.insert(operator);
            }
            Reply::Behind => {
                self.behind.insert(operator);
                if self.behind.len() >= OPERATORS && self.behind.len() > self.tips.len() {
                    *self = Self {
                        generation: self.generation + 1,
                        ..Self::default()
                    };
                }
            }
            Reply::Unclear => {}
        }
        reply
    }

    fn place(
        &mut self,
        operator: Operator,
        headers: &[Header],
        asked: &Locator,
        counts: bool,
    ) -> Reply {
        match reply_height(headers, asked) {
            Height::At(tip) => {
                self.extend(operator, headers, tip, counts);
                Reply::Tip(tip)
            }
            // Its chain ends under a newer block we asked with.
            Height::AtMost(_) => Reply::Behind,
            Height::Unplaced if headers.len() < FULL_REPLY => Reply::Unclear,
            Height::Unplaced => {
                let newest = asked
                    .first()
                    .filter(|(_, hash)| *hash == headers[0].prev_block);
                match newest {
                    // Our chain is 160 or more behind, after a pause, and this reply extends it.
                    Some((number, _)) if links(headers) => {
                        self.extend(operator, headers, number + headers.len() as u32, counts);
                        Reply::Unclear
                    }
                    _ => Reply::Behind,
                }
            }
        }
    }

    /// Takes the blocks of a linked reply whose last block is `tip`, once enough operators showed
    /// each.
    fn extend(&mut self, operator: Operator, headers: &[Header], tip: u32, counts: bool) {
        if !counts {
            return;
        }
        let first = tip + 1 - headers.len() as u32;
        for (number, header) in (first..).zip(headers) {
            let Ok(hash) = header.double_sha256() else {
                break;
            };
            self.shown(operator, hash);
            // Under the tip by a margin, since a node whose tip is the newest block we ask with
            // has nothing to send.
            if number + TIP_MARGIN <= tip
                && !self.chain.has(number)
                && self.is_shown_by_enough(&hash)
            {
                self.chain.insert(number, hash);
            }
        }
    }

    /// `operator` said `height` in its Version, and its reply right after put it at `number`.
    pub fn vote(&mut self, operator: Operator, height: i32, number: u32) {
        if self.votes.len() < MAX_VOTES {
            let offset = i64::from(height) - i64::from(number);
            self.votes.insert(operator, offset);
        }
    }

    /// The real height for our `number`, once enough operators have voted.
    pub fn height(&self, number: u32) -> Option<i32> {
        if self.votes.len() < OPERATORS {
            return None;
        }
        let mut votes: Vec<_> = self.votes.values().copied().collect();
        votes.sort_unstable();
        i32::try_from(i64::from(number) + votes[votes.len() / 2]).ok()
    }
}

#[cfg(test)]
mod tests {
    use ziggurat_zcash::protocol::payload::block::Block;

    use super::*;

    fn op(n: u8) -> Operator {
        [n; 16]
    }

    /// Headers that link by hash alone.
    fn chain(len: usize) -> Vec<Header> {
        let mut headers = vec![Block::testnet_1().header];
        while headers.len() < len {
            let mut next = headers[0].clone();
            next.prev_block = headers.last().unwrap().double_sha256().unwrap();
            headers.push(next);
        }
        headers
    }

    fn hash(header: &Header) -> Hash {
        header.double_sha256().unwrap()
    }

    /// Three operators have shown the first block and voted that it is block 1,000.
    fn started(chain: &[Header]) -> Heights {
        let mut heights = Heights::default();
        for n in 0..3 {
            assert!(heights.locator().is_empty());
            heights.shown(op(n), hash(&chain[0]));
        }
        for n in 0..3 {
            heights.vote(op(n), 1_000, FIRST);
        }
        heights
    }

    #[test]
    fn a_reply_after_a_known_block_gives_the_height() {
        let chain = chain(30);
        let mut heights = started(&chain);
        let asked = heights.locator();
        let Reply::Tip(tip) = heights.read(op(1), &chain[1..=8], &asked, true) else {
            panic!("the reply has a place");
        };
        assert_eq!(heights.height(tip), Some(1_008));
        // The first block is still the only one to ask with: one operator showed the rest.
        assert_eq!(heights.locator().len(), 1);

        heights.read(op(2), &chain[1..=8], &asked, true);
        heights.read(op(3), &chain[1..=8], &asked, true);
        // Now the chain runs to three under the tip, and a later reply is read from there.
        let asked = heights.locator();
        assert_eq!(heights.height(asked[0].0), Some(1_005));
        assert_eq!(
            heights.read(op(1), &chain[6..=20], &asked, true),
            Reply::Tip(FIRST + 20)
        );
    }

    #[test]
    fn one_operator_cannot_place_a_block_or_move_the_offset() {
        let real = chain(10);
        let mut heights = Heights::default();
        for _ in 0..9 {
            heights.shown(op(9), hash(&real[0]));
        }
        assert!(heights.locator().is_empty());

        let mut heights = started(&real);
        for height in [5, 9_000_000] {
            heights.vote(op(9), height, FIRST);
            assert_eq!(heights.height(FIRST), Some(1_000));
        }
        let mut fake = real[1..=8].to_vec();
        fake[7].timestamp += 1;
        let asked = heights.locator();
        for _ in 0..9 {
            heights.read(op(9), &fake, &asked, true);
        }
        assert_eq!(heights.locator().len(), 1);
    }

    #[test]
    fn a_node_that_knows_none_of_our_blocks_is_under_them_all() {
        let chain = chain(200);
        let mut heights = started(&chain[199..]);
        let asked = heights.locator();
        assert_eq!(
            heights.read(op(1), &chain[1..=160], &asked, true),
            Reply::Behind
        );
        // A short reply from elsewhere, and an empty one, say nothing.
        assert_eq!(
            heights.read(op(1), &chain[1..=5], &asked, true),
            Reply::Unclear
        );
        assert_eq!(heights.read(op(1), &[], &asked, true), Reply::Unclear);
    }

    #[test]
    fn no_height_is_given_before_enough_votes() {
        let mut heights = Heights::default();
        heights.vote(op(1), 1_000, FIRST);
        heights.vote(op(2), 1_001, FIRST);
        assert_eq!(heights.height(FIRST), None);
        heights.vote(op(3), 1_000, FIRST);
        assert_eq!(heights.height(FIRST), Some(1_000));
    }

    #[test]
    fn an_operator_that_shows_many_blocks_pushes_out_only_its_own() {
        let chain = chain(SHOWN_KEPT + 20);
        let mut heights = Heights::default();
        heights.shown(op(1), hash(&chain[0]));
        heights.shown(op(2), hash(&chain[0]));
        for header in &chain[1..] {
            heights.shown(op(9), hash(header));
        }
        assert_eq!(heights.shown[&op(9)].len(), SHOWN_KEPT);
        heights.shown(op(3), hash(&chain[0]));
        assert_eq!(heights.locator().len(), 1);
        heights.keep(|operator| *operator == op(1));
        assert_eq!(heights.shown.len(), 1);
    }

    #[test]
    fn a_full_reply_from_our_newest_block_catches_the_chain_up() {
        let chain = chain(200);
        let mut heights = started(&chain);
        let asked = heights.locator();
        // Our newest block is 160 or more under the tip, so every node sends a full reply.
        for n in 0..3 {
            assert_eq!(
                heights.read(op(n), &chain[1..=160], &asked, true),
                Reply::Unclear
            );
        }
        let asked = heights.locator();
        assert!(asked[0].0 > FIRST + 150);
        assert_eq!(
            heights.read(op(1), &chain[158..=170], &asked, true),
            Reply::Tip(FIRST + 170)
        );
    }

    #[test]
    fn a_full_reply_under_a_newer_block_is_behind() {
        let chain = chain(500);
        let mut heights = started(&chain);
        heights.chain.insert(FIRST + 400, hash(&chain[400]));
        let asked = heights.locator();
        assert_eq!(
            heights.read(op(1), &chain[1..=160], &asked, true),
            Reply::Behind
        );
    }

    #[test]
    fn a_reply_longer_than_zebra_sends_is_numbered_by_its_length() {
        let chain = chain(200);
        let mut heights = started(&chain);
        let asked = heights.locator();
        for n in 0..3 {
            heights.read(op(n), &chain[1..=170], &asked, true);
        }
        assert_eq!(heights.locator()[0], (FIRST + 167, hash(&chain[167])));
    }

    #[test]
    fn an_unconfirmed_first_block_starts_again_when_three_operators_know_none_of_ours() {
        let chain = chain(200);
        let mut heights = started(&chain[199..]);
        let asked = heights.locator();
        let full = &chain[1..=160];
        // A node that can't steer the chain, as zcashd, can't start it again either.
        for n in [1, 2, 3] {
            heights.read(op(n), full, &asked, false);
        }
        assert_eq!(heights.generation, 0);
        for n in [1, 2, 3] {
            assert_eq!(heights.read(op(n), full, &asked, true), Reply::Behind);
        }
        assert_eq!(heights.generation, 1);
        assert!(heights.locator().is_empty());
        assert_eq!(heights.height(FIRST), None);
    }

    #[test]
    fn three_operators_confirm_the_first_block_and_one_cannot() {
        let chain = chain(400);
        let reply = &chain[200..=205];
        let full = &chain[1..=160];
        // One reply, which one node can forge, leaves the restart on.
        let mut heights = started(&chain[199..]);
        let asked = heights.locator();
        assert_eq!(
            heights.read(op(1), reply, &asked, true),
            Reply::Tip(FIRST + 6)
        );
        for n in [2, 3, 4] {
            heights.read(op(n), full, &asked, true);
        }
        assert_eq!(heights.generation, 1);

        let mut heights = started(&chain[199..]);
        for n in [1, 2, 3] {
            heights.read(op(n), reply, &asked, true);
        }
        for n in [4, 5, 6, 7] {
            heights.read(op(n), full, &asked, true);
        }
        assert_eq!(heights.generation, 0);
    }
}
