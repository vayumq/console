// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Where partitions should live: a pure, deterministic planner (same cluster, same answer).
//! It keeps the copies that may stay, puts new ones in racks the partition does not use yet and
//! then on the least loaded broker, and leaves the preferred leader (the first replica) alone
//! unless that broker loses its copy or leaders are being spread.

use std::collections::{BTreeMap, BTreeSet};

/// More than this in one go is a plan nobody can review.
pub const MAX_MOVES: usize = 5000;

#[derive(Debug, Clone)]
pub struct Node {
    pub id: i32,
    pub rack: Option<String>,
    /// Why it cannot take copies now, e.g. "is not answering".
    pub down: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Part {
    pub topic: String,
    pub p: i32,
    pub leader: i32,
    /// The first one is the preferred leader.
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    /// Size of one copy; None = the cluster did not say.
    pub bytes: Option<i64>,
    pub moving: bool,
}

pub struct World {
    pub nodes: Vec<Node>,
    pub parts: Vec<Part>,
    /// Redpanda: only odd copy counts, picks the brokers itself when the count changes, and does
    /// not tie leadership to the order of the replicas.
    pub redpanda: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum How {
    /// Even out the chosen partitions over every broker.
    Spread,
    /// Keep the chosen partitions on these brokers only.
    Only(Vec<i32>),
    /// Move every partition off this broker (the selection is not used).
    Empty(i32),
    /// Give the chosen partitions this many copies.
    Copies(usize),
}

/// A topic, and which of its partitions (None = all).
pub type Pick = (String, Option<Vec<i32>>);

#[derive(Debug, Clone, PartialEq)]
pub struct Move {
    pub topic: String,
    pub p: i32,
    pub from: Vec<i32>,
    /// Empty: the cluster picks the brokers itself (Redpanda, when the number of copies changes).
    pub to: Vec<i32>,
}

impl Move {
    /// Brokers that get a new copy.
    pub fn adding(&self) -> impl Iterator<Item = i32> + '_ {
        self.to.iter().copied().filter(|b| !self.from.contains(b))
    }
}

/// "a-0, a-1, b-3 and 4 more"
fn names<'a>(it: impl Iterator<Item = &'a Part>) -> String {
    let all: Vec<String> = it.map(|x| format!("{}-{}", x.topic, x.p)).collect();
    let head = all.iter().take(3).cloned().collect::<Vec<_>>().join(", ");
    match all.len() {
        0..=3 => head,
        n => format!("{head} and {} more", n - 3),
    }
}

impl World {
    fn node(&self, id: i32) -> Option<&Node> {
        self.nodes.iter().find(|n| n.id == id)
    }

    /// Err unless `id` can take new copies.
    fn usable(&self, id: i32) -> Result<(), String> {
        match self.node(id) {
            None => Err(format!("There is no broker {id} in this cluster.")),
            Some(Node { down: Some(d), .. }) => {
                Err(format!("Broker {id} {d}, so it cannot take copies."))
            }
            Some(_) => Ok(()),
        }
    }

    fn picked(&self, select: &[Pick]) -> Result<Vec<usize>, String> {
        let mut out = BTreeSet::new();
        for (t, ps) in select {
            let all: Vec<usize> = (0..self.parts.len())
                .filter(|i| self.parts[*i].topic == *t)
                .collect();
            if all.is_empty() {
                return Err(format!("There is no topic {t}."));
            }
            match ps {
                None => out.extend(all),
                Some(ps) => {
                    for p in ps {
                        let i = all.iter().find(|i| self.parts[**i].p == *p);
                        out.insert(*i.ok_or_else(|| format!("{t} has no partition {p}."))?);
                    }
                }
            }
        }
        if out.is_empty() {
            return Err("Choose at least one topic or partition.".into());
        }
        Ok(out.into_iter().collect())
    }
}

/// Partitions whose replicas must change to get there. No moves = nothing to do.
pub fn plan(w: &World, select: &[Pick], how: &How) -> Result<Vec<Move>, String> {
    let pick = match how {
        How::Empty(b) => {
            let on: Vec<usize> = (0..w.parts.len())
                .filter(|i| w.parts[*i].replicas.contains(b))
                .collect();
            if on.is_empty() && w.node(*b).is_none() {
                return Err(format!("There is no broker {b} in this cluster."));
            }
            on
        }
        _ => w.picked(select)?,
    };
    let part = |i: &usize| &w.parts[*i];
    let busy = || pick.iter().map(part).filter(|x| x.moving);
    if busy().next().is_some() {
        return Err(format!(
            "Already moving: {}. Wait for it to finish, or cancel it first.",
            names(busy())
        ));
    }
    let dead = || pick.iter().map(part).filter(|x| x.leader < 0);
    if dead().next().is_some() {
        return Err(format!(
            "Offline, so there is nothing to copy from: {}. Bring its brokers back first.",
            names(dead())
        ));
    }

    // Brokers that may take new copies, and whether an existing copy may stay.
    let live: BTreeSet<i32> = w
        .nodes
        .iter()
        .filter(|n| n.down.is_none())
        .map(|n| n.id)
        .collect();
    let takers: BTreeSet<i32> = match how {
        How::Only(ids) => {
            if ids.is_empty() {
                return Err("Choose at least one broker.".into());
            }
            for b in ids {
                w.usable(*b)?;
            }
            ids.iter().copied().collect()
        }
        How::Empty(b) => live.iter().copied().filter(|x| x != b).collect(),
        How::Spread | How::Copies(_) => live,
    };
    let stays = |b: i32| match how {
        How::Only(_) => takers.contains(&b),
        How::Empty(x) => b != *x,
        How::Spread | How::Copies(_) => true,
    };
    let spread = matches!(how, How::Spread | How::Only(_));
    if *how == How::Spread {
        // A broker that is only restarting would otherwise be emptied by accident.
        let off = pick
            .iter()
            .flat_map(|i| &w.parts[*i].replicas)
            .find(|b| !takers.contains(b));
        if let Some(b) = off {
            return Err(format!(
                "Broker {b} holds some of these partitions and is not available. Bring it back, or empty it first."
            ));
        }
    }
    if let How::Copies(n) = how {
        if *n == 0 {
            return Err("A partition needs at least 1 copy.".into());
        }
        if w.redpanda && n % 2 == 0 {
            return Err(format!(
                "Redpanda only accepts an odd number of copies (1, 3, 5), not {n}."
            ));
        }
        if *n > takers.len() {
            return Err(format!(
                "{n} copies need {n} brokers, and only {} can take copies.",
                takers.len()
            ));
        }
        if w.redpanda {
            return copies_by_cluster(w, &pick, *n);
        }
    }

    let none = String::new();
    let rack = |b: i32| w.node(b).and_then(|n| n.rack.as_ref()).unwrap_or(&none);
    let racks = |r: &[i32]| r.iter().map(|b| rack(*b)).collect::<BTreeSet<_>>().len();

    // Load to even out: of the chosen partitions when spreading, else of the whole cluster.
    // `total` (whole cluster) settles ties.
    let mut load: BTreeMap<i32, i64> = BTreeMap::new();
    let mut lead: BTreeMap<i32, i64> = BTreeMap::new();
    let mut total: BTreeMap<i32, i64> = BTreeMap::new();
    let chosen: BTreeSet<usize> = pick.iter().copied().collect();
    for (i, x) in w.parts.iter().enumerate() {
        if chosen.contains(&i) {
            continue;
        }
        for b in &x.replicas {
            *total.entry(*b).or_default() += 1;
        }
        if !spread {
            for b in &x.replicas {
                *load.entry(*b).or_default() += 1;
            }
            if let Some(b) = x.replicas.first() {
                *lead.entry(*b).or_default() += 1;
            }
        }
    }
    let at = |m: &BTreeMap<i32, i64>, b: i32| m.get(&b).copied().unwrap_or(0);

    // 1. What stays.
    let mut now: Vec<Vec<i32>> = pick
        .iter()
        .map(|i| {
            let r = &w.parts[*i].replicas;
            r.iter().copied().filter(|b| stays(*b)).collect()
        })
        .collect();
    for b in now.iter().flatten() {
        *load.entry(*b).or_default() += 1;
        *total.entry(*b).or_default() += 1;
    }

    // 2. Drop or add copies, then use as many racks as there are.
    for (k, i) in pick.iter().enumerate() {
        let x = &w.parts[*i];
        let want = match how {
            How::Copies(n) => *n,
            _ => x.replicas.len(),
        };
        let r = &mut now[k];
        while r.len() > want {
            // Out-of-sync copies go first, then doubled racks; the preferred leader goes last.
            let gone = (0..r.len())
                .min_by_key(|j| {
                    let b = r[*j];
                    let doubled = r.iter().filter(|o| rack(**o) == rack(b)).count() > 1;
                    (x.isr.contains(&b), !doubled, *j == 0, -at(&load, b), b)
                })
                .expect("invariant: r is not empty");
            let b = r.remove(gone);
            *load.entry(b).or_default() -= 1;
            *total.entry(b).or_default() -= 1;
        }
        while r.len() < want {
            let next = takers
                .iter()
                .copied()
                .filter(|b| !r.contains(b))
                .min_by_key(|b| {
                    let same = r.iter().any(|o| rack(*o) == rack(*b));
                    (same, at(&load, *b), at(&total, *b), *b)
                });
            let Some(b) = next else {
                return Err(format!(
                    "{}-{} has {want} copies, and only {} can hold them. Use more brokers, or lower the number of copies first.",
                    x.topic,
                    x.p,
                    match r.len() {
                        1 => "1 broker".into(),
                        n => format!("{n} brokers"),
                    }
                ));
            };
            r.push(b);
            *load.entry(b).or_default() += 1;
            *total.entry(b).or_default() += 1;
        }
        loop {
            let used: BTreeSet<&String> = r.iter().map(|b| rack(*b)).collect();
            let doubled = (0..r.len())
                .filter(|j| r.iter().filter(|o| rack(**o) == rack(r[*j])).count() > 1)
                .min_by_key(|j| {
                    (
                        x.replicas.contains(&r[*j]),
                        *j == 0,
                        -at(&load, r[*j]),
                        r[*j],
                    )
                });
            let fresh = takers
                .iter()
                .copied()
                .filter(|b| !used.contains(rack(*b)))
                .min_by_key(|b| (at(&load, *b), at(&total, *b), *b));
            let (Some(j), Some(b)) = (doubled, fresh) else {
                break;
            };
            let old = std::mem::replace(&mut r[j], b);
            for m in [&mut load, &mut total] {
                *m.entry(old).or_default() -= 1;
                *m.entry(b).or_default() += 1;
            }
        }
    }

    // 3. Even out: one copy at a time from the fullest to the emptiest broker, cheapest first.
    // Every step lowers the sum of squares of the loads, so it ends.
    if spread {
        let mut on: BTreeMap<i32, BTreeSet<usize>> =
            takers.iter().map(|b| (*b, BTreeSet::new())).collect();
        for (k, r) in now.iter().enumerate() {
            for b in r {
                on.entry(*b).or_default().insert(k);
            }
        }
        'again: loop {
            let mut order: Vec<i32> = takers.iter().copied().collect();
            order.sort_by_key(|b| (at(&load, *b), at(&total, *b), *b));
            for from in order.iter().rev() {
                for to in &order {
                    if at(&load, *from) - at(&load, *to) < 2 {
                        break;
                    }
                    let best = on[from]
                        .iter()
                        .copied()
                        .filter(|k| !now[*k].contains(to))
                        .filter(|k| {
                            let swapped: Vec<i32> = now[*k]
                                .iter()
                                .map(|b| if b == from { *to } else { *b })
                                .collect();
                            racks(&swapped) >= racks(&now[*k])
                        })
                        .min_by_key(|k| {
                            let x = &w.parts[pick[*k]];
                            let one = x.bytes.unwrap_or(0) + 1;
                            // Moving a copy that is new anyway is free; undoing a move pays back.
                            let had = |b: &i32| i64::from(x.replicas.contains(b));
                            (one * (had(from) - had(to)), now[*k][0] == *from, *k)
                        });
                    let Some(k) = best else { continue };
                    for b in now[k].iter_mut().filter(|b| *b == from) {
                        *b = *to;
                    }
                    on.get_mut(from).expect("invariant: a taker").remove(&k);
                    on.get_mut(to).expect("invariant: a taker").insert(k);
                    for m in [&mut load, &mut total] {
                        *m.entry(*from).or_default() -= 1;
                        *m.entry(*to).or_default() += 1;
                    }
                    continue 'again;
                }
            }
            break;
        }
    }

    // 4. Order: copies that stay keep their order, and the first one keeps the lead.
    for (k, i) in pick.iter().enumerate() {
        let old = &w.parts[*i].replicas;
        now[k].sort_by_key(|b| old.iter().position(|o| o == b).unwrap_or(old.len()));
        if now[k][0] == old[0] {
            *lead.entry(old[0]).or_default() += 1;
        }
    }
    for (k, i) in pick.iter().enumerate() {
        let old = &w.parts[*i].replicas;
        if now[k][0] != old[0] {
            let j = (0..now[k].len())
                .min_by_key(|j| (at(&lead, now[k][*j]), *j))
                .expect("invariant: at least one copy");
            let b = now[k].remove(j);
            now[k].insert(0, b);
            *lead.entry(b).or_default() += 1;
        }
    }
    // Reordering costs no data. Redpanda ignores the order and balances leaders itself.
    // ponytail: direct swaps only (most to least loaded pair that shares a partition), no chains.
    if spread && !w.redpanda {
        'swap: loop {
            let mut order: Vec<i32> = takers.iter().copied().collect();
            order.sort_by_key(|b| (at(&lead, *b), *b));
            for from in order.iter().rev() {
                for to in &order {
                    if at(&lead, *from) - at(&lead, *to) < 2 {
                        break;
                    }
                    let k = (0..now.len()).find(|k| now[*k][0] == *from && now[*k].contains(to));
                    let Some(k) = k else { continue };
                    let j = now[k].iter().position(|b| b == to);
                    now[k].swap(0, j.expect("invariant: just checked"));
                    *lead.entry(*from).or_default() -= 1;
                    *lead.entry(*to).or_default() += 1;
                    continue 'swap;
                }
            }
            break;
        }
    }

    let moves: Vec<Move> = pick
        .iter()
        .zip(now)
        .filter(|(i, to)| {
            let from = &w.parts[**i].replicas;
            if w.redpanda {
                sorted(from) != sorted(to)
            } else {
                from != to
            }
        })
        .map(|(i, to)| Move {
            topic: w.parts[*i].topic.clone(),
            p: w.parts[*i].p,
            from: w.parts[*i].replicas.clone(),
            to,
        })
        .collect();
    limited(moves)
}

fn limited(m: Vec<Move>) -> Result<Vec<Move>, String> {
    if m.len() > MAX_MOVES {
        return Err(format!(
            "That would move {} partitions. Move at most {MAX_MOVES} at a time: choose fewer topics.",
            m.len()
        ));
    }
    Ok(m)
}

fn sorted(v: &[i32]) -> Vec<i32> {
    let mut v = v.to_vec();
    v.sort_unstable();
    v
}

/// Redpanda sets the number of copies per topic (`replication.factor`) and places them itself.
fn copies_by_cluster(w: &World, pick: &[usize], n: usize) -> Result<Vec<Move>, String> {
    let chosen: BTreeSet<usize> = pick.iter().copied().collect();
    let topics: BTreeSet<&str> = pick.iter().map(|i| w.parts[*i].topic.as_str()).collect();
    if let Some(x) = w.parts.iter().enumerate().find(|(i, x)| {
        topics.contains(x.topic.as_str()) && !chosen.contains(i) && x.replicas.len() != n
    }) {
        return Err(format!(
            "Redpanda sets the number of copies for a whole topic: choose all partitions of {}.",
            x.1.topic
        ));
    }
    limited(
        pick.iter()
            .map(|i| &w.parts[*i])
            .filter(|x| x.replicas.len() != n)
            .map(|x| Move {
                topic: x.topic.clone(),
                p: x.p,
                from: x.replicas.clone(),
                to: vec![],
            })
            .collect(),
    )
}

/// Why a reviewed plan may not be applied.
#[derive(Debug, PartialEq)]
pub enum No {
    /// The request itself is wrong.
    Bad(String),
    /// The cluster is no longer as it was when the plan was made.
    Stale(String),
}

/// A plan the browser sends back, against the cluster as it is now. `copies` is set when the
/// cluster picks the brokers.
pub fn check(w: &World, moves: &[Move], copies: Option<usize>) -> Result<(), No> {
    let bad = |s: String| Err(No::Bad(s));
    if moves.is_empty() {
        return bad("Nothing to move.".into());
    }
    if moves.len() > MAX_MOVES {
        return bad(format!("Move at most {MAX_MOVES} partitions at a time."));
    }
    let at: BTreeMap<(&str, i32), &Part> = w
        .parts
        .iter()
        .map(|x| ((x.topic.as_str(), x.p), x))
        .collect();
    let mut seen = BTreeSet::new();
    for m in moves {
        let name = format!("{}-{}", m.topic, m.p);
        if !seen.insert((m.topic.as_str(), m.p)) {
            return bad(format!("{name} is in the plan twice."));
        }
        let stale = |why: &str| {
            Err(No::Stale(format!(
                "{name} {why} since this plan was made. Nothing was moved: review the plan again."
            )))
        };
        let Some(x) = at.get(&(m.topic.as_str(), m.p)) else {
            return stale("was deleted");
        };
        if x.moving {
            return stale("started moving");
        }
        if x.leader < 0 {
            return stale("went offline");
        }
        if sorted(&x.replicas) != sorted(&m.from) {
            return stale("changed brokers");
        }
        if copies.is_some() {
            if !m.to.is_empty() {
                return bad(
                    "Redpanda picks the brokers itself when the number of copies changes.".into(),
                );
            }
            continue;
        }
        let to = sorted(&m.to);
        if to.is_empty() || to.windows(2).any(|p| p[0] == p[1]) {
            return bad(format!("{name}: send different brokers, at least one."));
        }
        if w.redpanda && to.len() != x.replicas.len() {
            return bad(format!(
                "{name}: Redpanda sets the number of copies per topic."
            ));
        }
        for b in m.adding() {
            w.usable(b)
                .map_err(|e| No::Stale(format!("{e} Nothing was moved.")))?;
        }
    }
    if let Some(n) = copies {
        let select: Vec<Pick> = seen
            .iter()
            .map(|(t, p)| (t.to_string(), Some(vec![*p])))
            .collect();
        // Refuses even counts, too few brokers, and topics chosen in part.
        plan(w, &select, &How::Copies(n)).map_err(No::Bad)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: i32, rack: Option<&str>) -> Node {
        Node {
            id,
            rack: rack.map(str::to_string),
            down: None,
        }
    }

    fn part(topic: &str, p: i32, replicas: &[i32]) -> Part {
        Part {
            topic: topic.into(),
            p,
            leader: replicas[0],
            replicas: replicas.to_vec(),
            isr: replicas.to_vec(),
            bytes: Some(100),
            moving: false,
        }
    }

    fn world(nodes: Vec<Node>, parts: Vec<Part>) -> World {
        World {
            nodes,
            parts,
            redpanda: false,
        }
    }

    fn bare(n: i32) -> Vec<Node> {
        (1..=n).map(|i| node(i, None)).collect()
    }

    fn all(w: &World) -> Vec<Pick> {
        let t: BTreeSet<String> = w.parts.iter().map(|x| x.topic.clone()).collect();
        t.into_iter().map(|t| (t, None)).collect()
    }

    /// The cluster after the moves finished.
    fn after(w: &World, moves: &[Move]) -> World {
        let mut parts = w.parts.clone();
        for m in moves {
            let x = parts
                .iter_mut()
                .find(|x| x.topic == m.topic && x.p == m.p)
                .unwrap();
            assert_eq!(x.replicas, m.from);
            (x.replicas, x.isr, x.leader) = (m.to.clone(), m.to.clone(), m.to[0]);
        }
        World {
            nodes: w.nodes.clone(),
            parts,
            redpanda: w.redpanda,
        }
    }

    fn spans(w: &World, of: impl Fn(&Part) -> Vec<i32>) -> i64 {
        let mut n: BTreeMap<i32, i64> = w.nodes.iter().map(|x| (x.id, 0)).collect();
        for b in w.parts.iter().flat_map(of) {
            *n.entry(b).or_default() += 1;
        }
        n.values().max().unwrap() - n.values().min().unwrap()
    }

    #[test]
    fn spreads_onto_a_new_broker_and_stops_there() {
        // Three brokers hold everything, broker 4 has just joined.
        let parts = (0..12)
            .map(|p| part("a", p, &[1 + p % 3, 1 + (p + 1) % 3]))
            .collect();
        let w = world(bare(4), parts);
        let m = plan(&w, &all(&w), &How::Spread).unwrap();
        // 24 copies over 4 brokers: exactly the 6 that belong on broker 4 are copied.
        assert_eq!(
            m.iter().flat_map(Move::adding).collect::<Vec<_>>(),
            vec![4; 6]
        );
        let done = after(&w, &m);
        assert_eq!(spans(&done, |x| x.replicas.clone()), 0);
        assert_eq!(spans(&done, |x| vec![x.replicas[0]]), 0);
        assert_eq!(plan(&done, &all(&done), &How::Spread).unwrap(), vec![]);
    }

    #[test]
    fn moves_the_smallest_partitions() {
        let mut parts: Vec<Part> = (0..4).map(|p| part("a", p, &[1])).collect();
        for (x, b) in parts.iter_mut().zip([900, 5, 800, 7]) {
            x.bytes = Some(b);
        }
        let w = world(bare(2), parts);
        let m = plan(&w, &all(&w), &How::Spread).unwrap();
        assert_eq!(m.iter().map(|m| m.p).collect::<Vec<_>>(), [1, 3]);
    }

    #[test]
    fn leaders_are_spread_without_copying() {
        let w = world(bare(3), (0..3).map(|p| part("a", p, &[1, 2, 3])).collect());
        let m = plan(&w, &all(&w), &How::Spread).unwrap();
        assert!(m.iter().all(|m| m.adding().count() == 0));
        assert_eq!(spans(&after(&w, &m), |x| vec![x.replicas[0]]), 0);
        // Redpanda ignores the order, so there is nothing to ask for.
        let rp = World {
            redpanda: true,
            ..w
        };
        assert_eq!(plan(&rp, &all(&rp), &How::Spread).unwrap(), vec![]);
    }

    #[test]
    fn copies_go_to_different_racks() {
        let racks = |r: [&str; 4]| (1..).zip(r).map(|(i, r)| node(i, Some(r))).collect();
        // Broker 4 is busier, but it is the only one in rack c.
        let mut parts: Vec<Part> = (0..5).map(|p| part("busy", p, &[4])).collect();
        parts.push(part("a", 0, &[1]));
        let w = world(racks(["a", "a", "b", "c"]), parts);
        let m = plan(&w, &[("a".into(), None)], &How::Copies(3)).unwrap();
        assert_eq!(m[0].to, [1, 3, 4]);
        // Both copies in one rack: one of them moves out, the preferred leader stays.
        let w = world(racks(["a", "a", "a", "b"]), vec![part("a", 0, &[2, 1])]);
        let m = plan(&w, &all(&w), &How::Spread).unwrap();
        assert_eq!(m[0].to, [2, 4]);
    }

    #[test]
    fn emptying_a_broker() {
        let parts = (0..9)
            .map(|p| part("a", p, &[1 + p % 3, 1 + (p + 1) % 3]))
            .collect();
        let w = world(bare(3), parts);
        let m = plan(&w, &[], &How::Empty(3)).unwrap();
        assert_eq!(m.len(), 6, "only partitions on broker 3");
        let done = after(&w, &m);
        assert!(done.parts.iter().all(|x| !x.replicas.contains(&3)));
        for m in &m {
            assert_eq!(
                m.to[0] == m.from[0],
                m.from[0] != 3,
                "the preferred leader stays if it can"
            );
        }
        assert_eq!(plan(&done, &[], &How::Empty(3)).unwrap(), vec![]);
        // It works for a broker that is already gone, not for one that never was.
        let gone = world(bare(2), vec![part("a", 0, &[1, 3])]);
        assert_eq!(plan(&gone, &[], &How::Empty(3)).unwrap()[0].to, [1, 2]);
        assert!(
            plan(&gone, &[], &How::Empty(9))
                .unwrap_err()
                .contains("no broker 9")
        );
        // Three copies do not fit on the two brokers left.
        let full = world(bare(3), vec![part("a", 0, &[1, 2, 3])]);
        let e = plan(&full, &[], &How::Empty(3)).unwrap_err();
        assert!(
            e.contains("a-0 has 3 copies, and only 2 brokers can hold them"),
            "{e}"
        );
    }

    #[test]
    fn dropping_copies_keeps_one_that_is_in_sync() {
        let mut x = part("a", 0, &[1, 2, 3]);
        (x.isr, x.leader) = (vec![3], 3);
        let w = world(bare(3), vec![x]);
        assert_eq!(plan(&w, &all(&w), &How::Copies(1)).unwrap()[0].to, [3]);
    }

    #[test]
    fn refuses_what_cannot_be_done() {
        let mut w = world(bare(3), vec![part("a", 0, &[1, 2]), part("a", 1, &[2, 3])]);
        let no = |w: &World, s: &[Pick], h: How| plan(w, s, &h).unwrap_err();
        let a = all(&w);
        assert!(no(&w, &[], How::Spread).contains("at least one topic"));
        assert!(no(&w, &[("b".into(), None)], How::Spread).contains("no topic b"));
        assert!(no(&w, &[("a".into(), Some(vec![7]))], How::Spread).contains("no partition 7"));
        assert!(no(&w, &a, How::Copies(4)).contains("only 3 can take"));
        assert!(no(&w, &a, How::Copies(0)).contains("at least 1"));
        assert!(no(&w, &a, How::Only(vec![])).contains("at least one broker"));
        assert!(no(&w, &a, How::Only(vec![1, 9])).contains("no broker 9"));
        assert!(no(&w, &a, How::Only(vec![1])).contains("2 copies, and only 1 broker can"));
        w.nodes[2].down = Some("is not answering".into());
        assert!(no(&w, &a, How::Only(vec![1, 3])).contains("Broker 3 is not answering"));
        assert!(no(&w, &a, How::Spread).contains("Broker 3 holds some"));
        w.parts[0].moving = true;
        w.parts[1].leader = -1;
        assert!(no(&w, &a, How::Copies(1)).contains("Already moving: a-0."));
        w.parts[0].moving = false;
        assert!(
            no(&w, &a, How::Copies(1)).contains("Offline, so there is nothing to copy from: a-1.")
        );
    }

    #[test]
    fn redpanda_sets_copies_per_topic() {
        let mut w = world(bare(3), vec![part("a", 0, &[1]), part("a", 1, &[2])]);
        w.redpanda = true;
        let a = all(&w);
        assert!(
            plan(&w, &a, &How::Copies(2))
                .unwrap_err()
                .contains("odd number")
        );
        let one = [("a".to_string(), Some(vec![0]))];
        assert!(
            plan(&w, &one, &How::Copies(3))
                .unwrap_err()
                .contains("all partitions of a")
        );
        let m = plan(&w, &a, &How::Copies(3)).unwrap();
        assert!(m.len() == 2 && m.iter().all(|m| m.to.is_empty()));
        assert_eq!(check(&w, &m, Some(3)), Ok(()));
        assert!(matches!(check(&w, &m[..1], Some(3)), Err(No::Bad(_))));
        assert!(matches!(check(&w, &m, None), Err(No::Bad(_))));
        assert_eq!(plan(&w, &a, &How::Copies(1)).unwrap(), vec![]);
        // Half done (cancelled in between): the rest alone is enough.
        w.parts[1].replicas = vec![1, 2, 3];
        let m = plan(&w, &a, &How::Copies(3)).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(check(&w, &m, Some(3)), Ok(()));
    }

    #[test]
    fn a_reviewed_plan_is_checked_again() {
        let mv = |from: &[i32], to: &[i32]| {
            [Move {
                topic: "a".into(),
                p: 0,
                from: from.into(),
                to: to.into(),
            }]
        };
        let mut w = world(bare(3), vec![part("a", 0, &[1, 2])]);
        let stale = |w: &World, m: &[Move]| matches!(check(w, m, None), Err(No::Stale(_)));
        let bad = |w: &World, m: &[Move]| matches!(check(w, m, None), Err(No::Bad(_)));
        assert_eq!(check(&w, &mv(&[1, 2], &[1, 3]), None), Ok(()));
        assert!(stale(&w, &mv(&[1, 3], &[1, 2])));
        assert!(stale(&w, &mv(&[1, 2], &[1, 9])));
        assert!(bad(&w, &mv(&[1, 2], &[])));
        assert!(bad(&w, &mv(&[1, 2], &[3, 3])));
        assert!(bad(&w, &[]));
        let twice = [mv(&[1, 2], &[1, 3]), mv(&[1, 2], &[1, 3])].concat();
        assert!(bad(&w, &twice));
        w.parts[0].moving = true;
        assert!(stale(&w, &mv(&[1, 2], &[1, 3])));
        w.parts.clear();
        assert!(stale(&w, &mv(&[1, 2], &[1, 3])));
    }

    /// A small generator, so a failure repeats.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
        fn some_of(&mut self, from: &[i32], n: usize) -> Vec<i32> {
            let mut v = from.to_vec();
            (0..n).map(|_| v.remove(self.below(v.len()))).collect()
        }
    }

    #[test]
    fn invariants_hold_on_generated_clusters() {
        let (mut planned, mut refused) = (0, 0);
        for seed in 0..3000 {
            let mut g = Rng(seed);
            let n = 1 + g.below(8);
            let racks = g.below(5);
            let mut nodes: Vec<Node> = (0..n as i32)
                .map(|i| Node {
                    id: i * 3,
                    rack: (racks > 0).then(|| format!("r{}", g.below(racks))),
                    down: None,
                })
                .collect();
            let ids: Vec<i32> = nodes.iter().map(|x| x.id).collect();
            let mut parts = vec![];
            for t in 0..1 + g.below(5) {
                let rf = 1 + g.below(n.min(4));
                for p in 0..1 + g.below(12) {
                    let mut x = part(&format!("t{t}"), p as i32, &g.some_of(&ids, rf));
                    x.bytes = (g.below(9) > 0).then(|| g.below(1000) as i64);
                    x.isr.truncate(1 + g.below(rf));
                    parts.push(x);
                }
            }
            if g.below(4) == 0 {
                nodes[0].down = Some("is not answering".into());
            }
            let w = World {
                nodes,
                parts,
                redpanda: g.below(4) == 0,
            };
            let mut select = all(&w);
            select.truncate(1 + g.below(select.len()));
            let how = match g.below(4) {
                0 => How::Spread,
                1 => {
                    let k = 1 + g.below(n);
                    How::Only(g.some_of(&ids, k))
                }
                2 => How::Empty(ids[g.below(n)]),
                _ => How::Copies(1 + g.below(n + 1)),
            };
            let got = plan(&w, &select, &how);
            assert_eq!(
                got,
                plan(&w, &select, &how),
                "seed {seed}: not deterministic"
            );
            let Ok(moves) = got else {
                refused += 1;
                continue;
            };
            planned += 1;
            let copies = match how {
                How::Copies(k) if w.redpanda => Some(k),
                _ => None,
            };
            if moves.is_empty() || copies.is_some() {
                assert!(
                    moves.is_empty() || check(&w, &moves, copies).is_ok(),
                    "seed {seed}"
                );
                continue;
            }
            assert_eq!(check(&w, &moves, None), Ok(()), "seed {seed}");
            let live = |b: i32| w.node(b).is_some_and(|x| x.down.is_none());
            for m in &moves {
                let x = w
                    .parts
                    .iter()
                    .find(|x| x.topic == m.topic && x.p == m.p)
                    .unwrap();
                let want = match how {
                    How::Copies(k) => k,
                    _ => x.replicas.len(),
                };
                assert_eq!(m.to.len(), want, "seed {seed} {m:?}");
                assert_eq!(
                    m.to.iter().collect::<BTreeSet<_>>().len(),
                    want,
                    "seed {seed} {m:?}"
                );
                assert!(m.adding().all(live), "seed {seed} {m:?}");
                assert_ne!(m.from, m.to, "seed {seed}");
                if matches!(how, How::Copies(_)) {
                    assert!(m.to.iter().any(|b| x.isr.contains(b)), "seed {seed} {m:?}");
                }
                match &how {
                    How::Only(ids) => assert!(m.to.iter().all(|b| ids.contains(b))),
                    How::Empty(b) => assert!(!m.to.contains(b)),
                    _ => {}
                }
                assert!(matches!(how, How::Empty(_)) || select.iter().any(|s| s.0 == m.topic));
                // As many racks as the usable brokers allow.
                let rack = |b: &i32| w.node(*b).unwrap().rack.clone();
                let usable: Vec<i32> = match &how {
                    How::Only(ids) => ids.clone(),
                    How::Empty(b) => ids.iter().copied().filter(|x| x != b && live(*x)).collect(),
                    _ => ids.iter().copied().filter(|x| live(*x)).collect(),
                };
                let most = usable
                    .iter()
                    .map(rack)
                    .collect::<BTreeSet<_>>()
                    .len()
                    .min(want);
                assert!(
                    m.to.iter().map(rack).collect::<BTreeSet<_>>().len() >= most,
                    "seed {seed} {m:?}"
                );
            }
            // Doing it leaves nothing more to do.
            let done = after(&w, &moves);
            assert_eq!(
                plan(&done, &select, &how),
                Ok(vec![]),
                "seed {seed} {how:?}"
            );
            // Without racks, spreading everything ends even.
            let up = w.nodes.iter().all(|x| x.down.is_none());
            if how == How::Spread && racks == 0 && up && select.len() == all(&w).len() {
                assert!(spans(&done, |x| x.replicas.clone()) <= 1, "seed {seed}");
            }
        }
        assert!(
            planned > 1500 && refused > 100,
            "{planned} planned, {refused} refused"
        );
    }

    #[test]
    fn a_large_cluster_is_planned_quickly() {
        let mut g = Rng(1);
        let nodes: Vec<Node> = (0..60)
            .map(|i| node(i, Some(["a", "b", "c"][i as usize % 3])))
            .collect();
        let old: Vec<i32> = (0..50).collect(); // ten brokers have just joined
        let parts = (0..20_000)
            .map(|p| part(&format!("t{:03}", p / 50), p % 50, &g.some_of(&old, 3)))
            .collect();
        let w = world(nodes, parts);
        let t = std::time::Instant::now();
        let e = plan(&w, &all(&w), &How::Spread).unwrap_err();
        assert!(e.contains("Move at most 5000"), "{e}");
        assert!(plan(&w, &[], &How::Empty(7)).unwrap().len() > 1000);
        assert!(t.elapsed().as_secs() < 60, "{:?}", t.elapsed());
    }
}
