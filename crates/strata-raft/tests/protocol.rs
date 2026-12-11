//! Raft scenarios on a simulated cluster: elections, replication, failures and reads.

mod sim;

use proptest::prelude::*;
use sim::Sim;
use strata_raft::{MembershipChange, NotLeader, ProposeError, Role};

#[test]
fn a_single_node_leads_itself() {
    let mut sim = Sim::new(1, 7);
    let leader = sim.wait_for_leader();
    assert_eq!(leader, 1);
    sim.propose(1, b"a").unwrap();
    assert_eq!(sim.commands(1), vec![b"a".to_vec()]);
    assert!(sim.read(1, 9));
    assert_eq!(sim.reads[&1].last().unwrap().index, Some(2));
}

#[test]
fn clusters_elect_one_leader_that_everyone_follows() {
    for size in [3, 5] {
        for seed in 0..20 {
            let mut sim = Sim::new(size, seed);
            let leader = sim.wait_for_leader();
            sim.run(5);
            for id in sim.ids() {
                let node = sim.node(id);
                assert_eq!(node.leader(), Some(leader), "size {size} seed {seed}");
                let expected = if id == leader {
                    Role::Leader
                } else {
                    Role::Follower
                };
                assert_eq!(node.role(), expected);
            }
        }
    }
}

#[test]
fn commands_reach_every_node_in_order() {
    let mut sim = Sim::new(5, 1);
    let leader = sim.wait_for_leader();
    let commands: Vec<Vec<u8>> = (0..50u32).map(|i| i.to_le_bytes().to_vec()).collect();
    for command in &commands {
        sim.propose(leader, command).unwrap();
    }
    sim.run(3);
    for id in sim.ids() {
        assert_eq!(sim.commands(id), commands, "node {id}");
    }
}

#[test]
fn followers_reject_proposals_and_name_the_leader() {
    let mut sim = Sim::new(3, 2);
    let leader = sim.wait_for_leader();
    let follower = sim.ids().into_iter().find(|&id| id != leader).unwrap();
    let err = sim
        .node_mut(follower)
        .propose(vec![b"x".to_vec()])
        .unwrap_err();
    assert!(
        matches!(err, strata_raft::ProposeError::NotLeader(NotLeader { leader: Some(l) }) if l == leader)
    );
    assert_eq!(
        sim.node_mut(follower).read_index(1),
        Err(NotLeader {
            leader: Some(leader)
        })
    );
}

#[test]
fn a_new_leader_keeps_committed_entries_and_the_old_one_catches_up() {
    let mut sim = Sim::new(3, 3);
    let first = sim.wait_for_leader();
    sim.propose(first, b"before").unwrap();
    sim.run(2);

    sim.crash(first);
    let second = sim.wait_for_leader();
    assert_ne!(second, first);
    sim.propose(second, b"after").unwrap();
    sim.run(2);

    sim.restart(first);
    sim.run(5);
    for id in sim.ids() {
        assert_eq!(
            sim.commands(id),
            vec![b"before".to_vec(), b"after".to_vec()],
            "node {id}"
        );
    }
}

#[test]
fn a_leader_cut_off_from_the_majority_steps_down_and_loses_its_uncommitted_entries() {
    let mut sim = Sim::new(5, 4);
    let old = sim.wait_for_leader();
    sim.propose(old, b"committed").unwrap();
    sim.run(2);

    sim.isolate(&[old]);
    sim.propose(old, b"lost").unwrap();
    sim.run(30);
    assert_eq!(sim.node(old).role(), Role::Follower, "check-quorum");

    let new = sim.leader().unwrap();
    assert_ne!(new, old);
    sim.propose(new, b"kept").unwrap();
    sim.run(2);

    sim.heal();
    sim.run(10);
    for id in sim.ids() {
        assert_eq!(
            sim.commands(id),
            vec![b"committed".to_vec(), b"kept".to_vec()],
            "node {id}"
        );
    }
}

#[test]
fn an_isolated_follower_does_not_raise_its_term_or_disrupt_the_leader() {
    let mut sim = Sim::new(3, 5);
    let leader = sim.wait_for_leader();
    let term = sim.node(leader).term();
    let follower = sim.ids().into_iter().find(|&id| id != leader).unwrap();

    sim.isolate(&[follower]);
    sim.run(200);
    assert_eq!(sim.node(follower).term(), term, "pre-vote keeps the term");

    sim.heal();
    sim.run(20);
    assert_eq!(sim.leader(), Some(leader));
    assert_eq!(sim.node(leader).term(), term);
}

#[test]
fn a_follower_with_a_diverging_log_is_repaired() {
    let mut sim = Sim::new(3, 6);
    let old = sim.wait_for_leader();
    sim.propose(old, b"shared").unwrap();
    sim.run(2);

    // The old leader appends entries no one else gets.
    sim.isolate(&[old]);
    for i in 0..20u8 {
        sim.propose(old, &[b'x', i]).unwrap();
    }
    sim.run(30);
    let new = sim.leader().unwrap();
    for i in 0..5u8 {
        sim.propose(new, &[b'y', i]).unwrap();
    }
    sim.run(2);

    sim.heal();
    sim.run(10);
    let expected: Vec<Vec<u8>> = std::iter::once(b"shared".to_vec())
        .chain((0..5u8).map(|i| vec![b'y', i]))
        .collect();
    for id in sim.ids() {
        assert_eq!(sim.commands(id), expected, "node {id}");
        assert_eq!(
            sim.node(id).status().last_index,
            sim.node(new).status().last_index
        );
    }
}

#[test]
fn reads_need_a_majority_and_fail_when_leadership_is_lost() {
    let mut sim = Sim::new(3, 8);
    let leader = sim.wait_for_leader();
    sim.propose(leader, b"v").unwrap();
    sim.run(1);

    assert!(sim.read(leader, 1));
    sim.deliver_all();
    let commit = sim.node(leader).status().commit;
    assert_eq!(
        sim.reads[&leader],
        vec![strata_raft::ReadState {
            ctx: 1,
            index: Some(commit)
        }]
    );

    sim.isolate(&[leader]);
    assert!(sim.read(leader, 2));
    sim.deliver_all();
    assert_eq!(
        sim.reads[&leader].len(),
        1,
        "no majority confirmed the read"
    );
    sim.run(30);
    assert_eq!(
        sim.reads[&leader].last(),
        Some(&strata_raft::ReadState {
            ctx: 2,
            index: None
        })
    );
}

#[test]
fn a_new_leader_answers_reads_only_after_committing_in_its_term() {
    let mut sim = Sim::new(3, 9);
    let leader = sim.wait_for_leader();
    sim.run(2);
    sim.crash(leader);
    // Run tick by tick until someone wins, then read before delivering anything else.
    let new = loop {
        sim.tick_all();
        if let Some(new) = sim.leader().filter(|&id| id != leader) {
            break new;
        }
        sim.deliver_one();
    };
    // Its no-op is not committed yet.
    assert!(sim.read(new, 5));
    assert_eq!(sim.reads[&new], []);
    sim.run(3);
    let read = sim.reads[&new].last().copied().unwrap();
    assert_eq!(read.ctx, 5);
    assert!(read.index.unwrap() >= sim.node(new).status().last_index);
}

#[test]
fn a_restarted_cluster_keeps_its_log() {
    let mut sim = Sim::new(3, 10);
    let leader = sim.wait_for_leader();
    for i in 0..10u8 {
        sim.propose(leader, &[i]).unwrap();
    }
    sim.run(3);
    for id in sim.ids() {
        sim.crash(id);
    }
    for id in sim.ids() {
        sim.restart(id);
    }
    let leader = sim.wait_for_leader();
    sim.propose(leader, b"more").unwrap();
    sim.run(3);
    let expected: Vec<Vec<u8>> = (0..10u8)
        .map(|i| vec![i])
        .chain(std::iter::once(b"more".to_vec()))
        .collect();
    for id in sim.ids() {
        assert_eq!(sim.commands(id), expected, "node {id}");
    }
}

#[test]
fn a_follower_that_fell_behind_the_compacted_log_receives_a_snapshot() {
    let mut sim = Sim::new(3, 11);
    sim.snapshot_every = Some(10);
    sim.snapshot_margin = 3;
    // Small chunks, so the snapshot takes several messages.
    sim.set_chunk_bytes(64);
    let leader = sim.wait_for_leader();
    let follower = sim.ids().into_iter().find(|&id| id != leader).unwrap();
    sim.crash(follower);
    for i in 0..60u8 {
        sim.propose(leader, &[i; 8]).unwrap();
        sim.run(1);
    }
    let status = sim.node(leader).status();
    assert!(
        status.first_index > 40,
        "the leader compacted its log: {status:?}"
    );

    sim.restart(follower);
    sim.run(40);
    assert!(sim.snapshots_installed >= 1);
    let expected: Vec<Vec<u8>> = (0..60u8).map(|i| vec![i; 8]).collect();
    assert_eq!(sim.commands(follower), expected);
    assert_eq!(sim.commands(leader), expected);

    // It keeps up from the log afterwards, and survives a restart from its snapshot.
    sim.propose(leader, b"after").unwrap();
    sim.run(3);
    sim.crash(follower);
    sim.restart(follower);
    sim.run(3);
    assert_eq!(sim.commands(follower).last().unwrap(), b"after");
}

#[test]
fn a_follower_just_behind_the_snapshot_catches_up_from_the_log() {
    let mut sim = Sim::new(3, 12);
    sim.snapshot_every = Some(10);
    sim.snapshot_margin = 50;
    let leader = sim.wait_for_leader();
    let follower = sim.ids().into_iter().find(|&id| id != leader).unwrap();
    sim.crash(follower);
    for i in 0..20u8 {
        sim.propose(leader, &[i]).unwrap();
        sim.run(1);
    }
    sim.restart(follower);
    sim.run(10);
    assert_eq!(
        sim.snapshots_installed, 0,
        "the margin kept the entries it needed"
    );
    assert_eq!(sim.commands(follower).len(), 20);
}

/// What the random schedule does at each step.
#[derive(Debug, Clone)]
enum Action {
    Tick,
    Deliver(u8),
    Propose(u8),
    Read(u8),
    Isolate(Vec<u8>),
    Heal,
    Crash(u8),
    Restart(u8),
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        12 => Just(Action::Tick),
        15 => (1..40u8).prop_map(Action::Deliver),
        6 => any::<u8>().prop_map(Action::Propose),
        2 => any::<u8>().prop_map(Action::Read),
        2 => prop::collection::vec(any::<u8>(), 1..3).prop_map(Action::Isolate),
        2 => Just(Action::Heal),
        1 => any::<u8>().prop_map(Action::Crash),
        2 => any::<u8>().prop_map(Action::Restart),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Under message loss, reordering, partitions and crashes, no two leaders share a
    /// term and no two nodes apply different entries at one index (checked by the
    /// simulator on every step). Once the faults stop, the cluster elects a leader and
    /// every node applies the same log.
    #[test]
    fn random_faults_never_break_safety(
        seed in any::<u64>(),
        size in prop_oneof![Just(3u64), Just(5u64)],
        snapshots in any::<bool>(),
        actions in prop::collection::vec(action(), 1..800),
    ) {
        // Short timeouts, so the schedule goes through many elections.
        let mut sim = Sim::with_election_ticks(size, seed, 3);
        if snapshots {
            // Frequent snapshots in small chunks, compacting almost the whole log.
            sim.snapshot_every = Some(4);
            sim.snapshot_margin = 1;
            sim.set_chunk_bytes(16);
        }
        sim.drop_percent = 10;
        sim.reorder = true;
        let pick = |n: u8| u64::from(n) % size + 1;
        let mut proposed = 0u32;
        for action in actions {
            match action {
                Action::Tick => sim.tick_all(),
                Action::Deliver(n) => {
                    for _ in 0..n {
                        sim.deliver_one();
                    }
                }
                Action::Propose(n) => {
                    let id = pick(n);
                    if sim.is_up(id) {
                        proposed += 1;
                        sim.propose(id, &proposed.to_le_bytes());
                    }
                }
                Action::Read(n) => {
                    let id = pick(n);
                    if sim.is_up(id) {
                        sim.read(id, u64::from(n));
                    }
                }
                Action::Isolate(ids) => {
                    let ids: Vec<u64> = ids.into_iter().map(pick).collect();
                    sim.isolate(&ids);
                }
                Action::Heal => sim.heal(),
                Action::Crash(n) => {
                    let id = pick(n);
                    let up = sim.ids().into_iter().filter(|&id| sim.is_up(id)).count();
                    if sim.is_up(id) && up > 1 {
                        sim.crash(id);
                    }
                }
                Action::Restart(n) => {
                    let id = pick(n);
                    if !sim.is_up(id) {
                        sim.restart(id);
                    }
                }
            }
        }

        // Liveness once the network is healthy again.
        sim.heal();
        sim.drop_percent = 0;
        sim.reorder = false;
        for id in sim.ids() {
            if !sim.is_up(id) {
                sim.restart(id);
            }
        }
        let leader = sim.wait_for_leader();
        sim.propose(leader, b"final").unwrap();
        sim.run(20);
        let expected = sim.applied[&leader].clone();
        prop_assert!(sim.committed_len() >= 2);
        prop_assert_eq!(expected.last().map(|e| e.payload.clone()),
            Some(strata_raft::Payload::Command(b"final".to_vec())));
        for id in sim.ids() {
            prop_assert_eq!(&sim.applied[&id], &expected, "node {}", id);
        }
    }
}

fn add(id: u64) -> MembershipChange {
    MembershipChange::Add {
        id,
        label: format!("node-{id}"),
    }
}

fn members_of(sim: &Sim, id: u64) -> Vec<u64> {
    sim.node(id).membership().keys().copied().collect()
}

/// Proposes `change` on the current leader, retrying while an earlier change commits.
fn change(sim: &mut Sim, change: &MembershipChange) -> u64 {
    for _ in 0..100 {
        let leader = sim.wait_for_leader();
        match sim.change(leader, change.clone()) {
            Ok(index) => {
                sim.run(5);
                return index;
            }
            Err(ProposeError::ChangeInProgress | ProposeError::NotLeader(_)) => sim.run(2),
            Err(err) => panic!("{err}"),
        }
    }
    panic!("the change never went through");
}

#[test]
fn an_added_node_catches_up_and_counts_toward_the_majority() {
    let mut sim = Sim::new(3, 11);
    let leader = sim.wait_for_leader();
    for i in 0..20u32 {
        sim.propose(leader, &i.to_le_bytes()).unwrap();
    }
    sim.run(2);
    sim.add_node(4);
    assert!(sim.node(4).membership().is_empty());
    sim.run(30);
    assert_eq!(
        sim.node(4).role(),
        Role::Follower,
        "a non-member never campaigns"
    );
    assert_eq!(sim.node(4).term(), 0);

    change(&mut sim, &add(4));
    for id in sim.ids() {
        assert_eq!(members_of(&sim, id), [1, 2, 3, 4], "node {id}");
    }
    assert_eq!(sim.commands(4), sim.commands(leader));
    assert_eq!(sim.node(4).membership()[&4], "node-4");

    // Four members: a majority is three. With two down, nothing commits.
    let leader = sim.wait_for_leader();
    let others: Vec<u64> = sim.ids().into_iter().filter(|&id| id != leader).collect();
    sim.crash(others[0]);
    sim.propose(leader, b"three of four").unwrap();
    sim.run(3);
    assert_eq!(
        sim.commands(4).last().map(Vec::as_slice),
        Some(&b"three of four"[..])
    );
    sim.crash(others[1]);
    let before = sim.commands(leader).len();
    sim.propose(leader, b"two of four").unwrap();
    sim.run(3);
    assert_eq!(
        sim.commands(leader).len(),
        before,
        "two of four is not a majority"
    );
}

#[test]
fn a_removed_follower_is_left_out_and_never_disrupts() {
    let mut sim = Sim::new(3, 12);
    let leader = sim.wait_for_leader();
    let removed = sim.ids().into_iter().find(|&id| id != leader).unwrap();
    change(&mut sim, &MembershipChange::Remove { id: removed });
    let leader = sim.wait_for_leader();
    assert_eq!(members_of(&sim, leader).len(), 2);
    // The removed node hears nothing more; its campaigns must not disturb the others.
    let term = sim.node(leader).term();
    sim.run(100);
    assert_eq!(sim.leader(), Some(leader));
    assert_eq!(sim.node(leader).term(), term);
    sim.propose(leader, b"after").unwrap();
    sim.run(3);
    let remaining: Vec<u64> = members_of(&sim, leader);
    for id in remaining {
        assert_eq!(
            sim.commands(id).last().map(Vec::as_slice),
            Some(&b"after"[..])
        );
    }
    assert!(!sim.commands(removed).contains(&b"after".to_vec()));
}

#[test]
fn a_leader_that_removes_itself_steps_down_once_the_change_commits() {
    let mut sim = Sim::new(3, 13);
    let leader = sim.wait_for_leader();
    let index = sim
        .change(leader, MembershipChange::Remove { id: leader })
        .unwrap();
    assert_eq!(
        sim.node(leader).role(),
        Role::Leader,
        "leads until it commits"
    );
    sim.run(3);
    assert!(sim.node(leader).status().commit >= index);
    assert_ne!(sim.node(leader).role(), Role::Leader);
    assert!(!sim.node(leader).is_member());

    let next = sim.wait_for_leader();
    assert_ne!(next, leader);
    sim.propose(next, b"new leader").unwrap();
    sim.run(30);
    assert_ne!(
        sim.node(leader).role(),
        Role::Leader,
        "a removed node never campaigns"
    );
    assert_eq!(members_of(&sim, next).len(), 2);
}

#[test]
fn changes_go_one_at_a_time_and_must_make_sense() {
    let mut sim = Sim::new(3, 14);
    let leader = sim.wait_for_leader();
    sim.add_node(4);
    sim.add_node(5);
    sim.change(leader, add(4)).unwrap();
    assert!(matches!(
        sim.change(leader, add(5)),
        Err(ProposeError::ChangeInProgress)
    ));
    sim.run(5);
    sim.change(leader, add(5)).unwrap();
    sim.run(5);
    for (bad, why) in [
        (add(5), "already a member"),
        (MembershipChange::Remove { id: 9 }, "not a member"),
        (add(0), "zero"),
    ] {
        let err = sim.change(leader, bad).unwrap_err();
        assert!(
            matches!(&err, ProposeError::InvalidChange(reason) if reason.contains(why)),
            "{err}"
        );
    }
    let follower = sim.ids().into_iter().find(|&id| id != leader).unwrap();
    assert!(matches!(
        sim.change(follower, add(6)),
        Err(ProposeError::NotLeader(_))
    ));

    let mut single = Sim::new(1, 15);
    single.wait_for_leader();
    assert!(matches!(
        single.change(1, MembershipChange::Remove { id: 1 }),
        Err(ProposeError::InvalidChange(_))
    ));
}

#[test]
fn a_new_node_learns_the_membership_from_a_snapshot_and_keeps_it_across_restarts() {
    let mut sim = Sim::new(3, 16);
    sim.snapshot_every = Some(10);
    sim.snapshot_margin = 0;
    sim.wait_for_leader();
    sim.add_node(4);
    change(&mut sim, &add(4));
    for i in 0..60u32 {
        let leader = sim.wait_for_leader();
        sim.propose(leader, &i.to_le_bytes());
        sim.run(1);
    }
    sim.add_node(5);
    change(&mut sim, &add(5));
    sim.run(20);
    assert!(
        sim.snapshots_installed > 0,
        "node 5 started from a snapshot"
    );
    assert_eq!(members_of(&sim, 5), [1, 2, 3, 4, 5]);
    let leader = sim.wait_for_leader();
    let state = |id: u64| sim.node(id).status().applied;
    assert_eq!(state(5), state(leader));

    for id in [4, 5, 1] {
        sim.crash(id);
        sim.restart(id);
        assert_eq!(
            members_of(&sim, id),
            [1, 2, 3, 4, 5],
            "node {id} after a restart"
        );
    }
    let leader = sim.wait_for_leader();
    sim.propose(leader, b"end").unwrap();
    sim.run(10);
    for id in sim.ids() {
        assert_eq!(
            sim.commands(id).last().map(Vec::as_slice),
            Some(&b"end"[..]),
            "node {id}"
        );
    }
}

#[derive(Debug, Clone)]
enum Step {
    Tick,
    Deliver(u8),
    Propose,
    Add(u8),
    Remove(u8),
    Crash(u8),
    Restart(u8),
    Isolate(u8),
    Heal,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => Just(Step::Tick),
        6 => (1u8..30).prop_map(Step::Deliver),
        3 => Just(Step::Propose),
        1 => (1u8..=7).prop_map(Step::Add),
        1 => (1u8..=7).prop_map(Step::Remove),
        1 => (1u8..=7).prop_map(Step::Crash),
        1 => (1u8..=7).prop_map(Step::Restart),
        1 => (1u8..=7).prop_map(Step::Isolate),
        1 => Just(Step::Heal),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Members come and go while messages are lost and reordered, nodes crash and the
    /// network splits. The simulator checks on every step that no two leaders share a
    /// term and no two nodes commit different entries at one index; once the faults
    /// stop, the final members agree on the log.
    #[test]
    fn membership_changes_under_faults_keep_the_log_safe(
        seed in any::<u64>(),
        steps in prop::collection::vec(step(), 50..400),
        snapshots in any::<bool>(),
    ) {
        let mut sim = Sim::new(3, seed);
        sim.drop_percent = 10;
        sim.reorder = true;
        if snapshots {
            sim.snapshot_every = Some(8);
            sim.snapshot_margin = 2;
        }
        for id in 4..=7 {
            sim.add_node(id);
        }
        let mut proposed = 0u32;
        for step in steps {
            match step {
                Step::Tick => sim.tick_all(),
                Step::Deliver(n) => {
                    for _ in 0..n {
                        sim.deliver_one();
                    }
                }
                Step::Propose => {
                    if let Some(leader) = sim.leader() {
                        proposed += 1;
                        sim.propose(leader, &proposed.to_le_bytes());
                    }
                }
                Step::Add(id) | Step::Remove(id) => {
                    let id = u64::from(id);
                    if let Some(leader) = sim.leader() {
                        let change = if matches!(step, Step::Add(_)) {
                            add(id)
                        } else {
                            MembershipChange::Remove { id }
                        };
                        let _ = sim.change(leader, change);
                    }
                }
                Step::Crash(id) => {
                    let id = u64::from(id);
                    let up = sim.ids().into_iter().filter(|&id| sim.is_up(id)).count();
                    if sim.is_up(id) && up > 1 {
                        sim.crash(id);
                    }
                }
                Step::Restart(id) => {
                    let id = u64::from(id);
                    if !sim.is_up(id) {
                        sim.restart(id);
                    }
                }
                Step::Isolate(id) => sim.isolate(&[u64::from(id)]),
                Step::Heal => sim.heal(),
            }
        }

        sim.heal();
        sim.drop_percent = 0;
        sim.reorder = false;
        for id in sim.ids() {
            if !sim.is_up(id) {
                sim.restart(id);
            }
        }
        let mut done = false;
        for _ in 0..50 {
            let leader = sim.wait_for_leader();
            if sim.propose(leader, b"final").is_some() {
                sim.run(30);
                if sim.commands(leader).last().map(Vec::as_slice) == Some(&b"final"[..]) {
                    done = true;
                    break;
                }
            }
            sim.run(5);
        }
        prop_assert!(done, "the cluster never committed again");
        let leader = sim.leader().unwrap();
        let members = members_of(&sim, leader);
        let expected = sim.applied[&leader].clone();
        for id in members {
            prop_assert_eq!(members_of(&sim, id), members_of(&sim, leader), "node {}", id);
            prop_assert_eq!(&sim.applied[&id], &expected, "node {}", id);
        }
    }
}
