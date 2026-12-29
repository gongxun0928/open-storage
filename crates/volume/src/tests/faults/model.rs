//! A replayable controller model. Only logical allocations and terminal
//! decisions live in the model. It knows nothing about files, slots or GC.
use super::{fault, request, runner};
use crate::*;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{env, fs, path::Path};

struct Rng(u64);
impl Rng {
    fn pick(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
enum Op {
    Put(u64, u64),
    Retire(u64),
    Cancel(u64),
    Read(u64),
    Retry(u64),
    Advance(u64),
    Collect(u64),
    Close,
    Reap,
    // Retire a record while the source is copied, holding its old pin.
    Move(u64, u64),
}

fn allocation(id: u64) -> Allocation {
    Allocation {
        shard: 1,
        issue: id,
        id: Uuid::from_u128(id.into()),
    }
}

fn input(id: u64) -> (Object, Vec<u8>) {
    let mut object = request(id).object;
    let len = [1, 7, 128, 3840, 4097, 16384][id as usize % 6];
    let data: Vec<_> = (0..len)
        .map(|i| (id.wrapping_mul(97) + i * 17) as u8)
        .collect();
    object.allocation = allocation(id);
    object.len = data.len() as u32;
    object.sha256 = Sha256::digest(&data).into();
    (object, data)
}

fn intent(id: u64) -> Uuid {
    Uuid::from_u128(1_000_000 + id as u128)
}

fn choose(m: &Manifest, r: &mut Rng, id: u64) -> Op {
    let n = m.allocations.len() as u64;
    if n < 2 {
        return Op::Put(id, 1 + r.pick(3));
    }
    let live = m.allocations.keys().nth(r.pick(n) as usize).unwrap().issue;
    if n >= 16 {
        return Op::Retire(live);
    }
    match r.pick(12) {
        0 | 1 => Op::Put(id, 1 + r.pick(3)),
        2 => Op::Retire(live),
        3 => Op::Cancel(id),
        4 => Op::Read(live),
        5 => Op::Close,
        6 => Op::Reap,
        7 | 8 => Op::Move(live, r.pick(8)),
        9 => Op::Advance(id),
        _ if !m.terminal.is_empty() => {
            let old = m
                .terminal
                .keys()
                .nth(r.pick(m.terminal.len() as u64) as usize)
                .unwrap()
                .issue;
            if old < m.floors.get(&1).copied().unwrap_or(0) && r.pick(2) == 0 {
                Op::Collect(old)
            } else {
                Op::Retry(old)
            }
        }
        _ => Op::Read(live),
    }
}

fn predict(m: &mut Manifest, op: Op) -> Result<()> {
    match op {
        Op::Put(start, n) => {
            for id in start..start + n {
                let (obj, data) = input(id);
                assert!(
                    m.allocations
                        .insert(allocation(id), Content::verify(obj, &data)?)
                        .is_none()
                );
            }
        }
        Op::Move(id, _) | Op::Retire(id) | Op::Cancel(id) => {
            let (action, result) = if matches!(op, Op::Cancel(_)) {
                (Action::Cancel, Outcome::Fenced)
            } else {
                assert!(m.allocations.remove(&allocation(id)).is_some());
                (Action::Retire, Outcome::Retired)
            };
            assert!(
                m.terminal
                    .insert(
                        allocation(id),
                        Terminal {
                            intent: intent(id),
                            action,
                            result
                        }
                    )
                    .is_none()
            );
        }
        Op::Advance(f) => {
            m.floors.insert(1, f);
        }
        Op::Collect(id) => {
            m.terminal.remove(&allocation(id)).unwrap();
        }
        _ => (),
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
enum Cut {
    Copy,
    Swap,
    Reap,
    Seal,
}

#[derive(Serialize, Deserialize)]
struct Round {
    start: Manifest,
    ops: Vec<Op>,
    cut: Cut,
}

fn execute(v: &Volume, m: &Manifest, op: Op, cut: Option<Cut>) -> Result<()> {
    let session = v.session();
    let grant = |id, action| Grant {
        session,
        allocation: allocation(id),
        intent: intent(id),
        action,
    };
    match op {
        Op::Put(start, n) => {
            let data: Vec<_> = (start..start + n).map(input).collect();
            let batch: Vec<_> = data
                .iter()
                .map(|(object, b)| {
                    (
                        Ticket {
                            session,
                            object: *object,
                        },
                        b.as_slice(),
                    )
                })
                .collect();
            let proofs = v.seal_batch(&batch)?;
            assert_eq!(proofs, v.seal_batch(&batch)?);
            assert_eq!(proofs.len(), batch.len());
            for (r, (_, b)) in proofs.iter().zip(&data) {
                assert_eq!(&v.read(*r)?, b);
            }
        }
        Op::Retire(id) => assert_eq!(v.terminate(grant(id, Action::Retire))?, Outcome::Retired),
        Op::Cancel(id) => assert_eq!(v.terminate(grant(id, Action::Cancel))?, Outcome::Fenced),
        Op::Read(id) => {
            let proof = v.receipt(allocation(id))?;
            let data = input(id).1;
            let start = data.len() / 2;
            assert_eq!(v.read_range(proof, start..data.len())?, data[start..]);
        }
        Op::Retry(id) | Op::Collect(id) => {
            let t = m.terminal[&allocation(id)];
            let g = grant(id, t.action);
            assert_eq!(v.terminate(g)?, t.result);
            if matches!(op, Op::Collect(_)) {
                v.forget_confirmed(DeleteAck {
                    grant: g,
                    result: t.result,
                })?;
            }
            let (object, data) = input(id);
            assert!(v.seal(Ticket { session, object }, &data).is_err());
        }
        Op::Advance(f) => v.advance_floor(session, 1, f)?,
        Op::Close => {
            v.close_active()?;
        }
        Op::Reap => {
            v.reap()?;
        }
        Op::Move(id, extra) => {
            v.close_active()?;
            let proof = v.receipt(allocation(id))?;
            let pin = v.pin(proof)?;
            // Only the driver needs a physical selector. The oracle never
            // derives the expected survivor set from a segment or bitmap.
            let source = v.catalog.read().index[&allocation(id)].sid;
            let mut sources = vec![source];
            sources.extend(
                v.segments()
                    .into_iter()
                    .filter(|s| s.id != source && s.state == State::Closed && s.live > 0)
                    .take(extra as usize)
                    .map(|s| s.id),
            );
            v.compact_with(&sources, || {
                assert_eq!(v.terminate(grant(id, Action::Retire))?, Outcome::Retired);
                if cut == Some(Cut::Copy) {
                    fault::crash_now()?;
                }
                Ok(())
            })?;
            if cut == Some(Cut::Swap) {
                fault::crash_now()?;
            }
            assert!(v.read(proof).is_err());
            assert!(!v.reap()?.contains(&source));
            assert_eq!(pin.read()?, input(id).1);
            drop(pin);
            assert!(v.reap()?.contains(&source));
        }
    }
    Ok(())
}

fn verify(v: &Volume, m: &Manifest) -> Result<()> {
    assert_eq!(&v.manifest()?, m);
    for (&a, &content) in &m.allocations {
        let r = v.receipt(a)?;
        assert_eq!(
            r,
            Receipt {
                session: v.session(),
                content
            }
        );
        assert_eq!(v.read(r)?, input(a.issue).1);
    }
    for a in m.terminal.keys() {
        assert!(v.receipt(*a).is_err());
    }
    v.scrub()
}

fn resume(path: &Path, epoch: u64, m: &Manifest) -> Result<Volume> {
    let session = Session {
        mount: epoch,
        ..request(1).session
    };
    Volume::open(
        path,
        Permit {
            session,
            expected: m.clone(),
            cancel: Default::default(),
        },
    )
}

fn child(index: usize) -> Result<()> {
    let round: Round = bincode::deserialize(&fs::read("round")?)?;
    let mut m = round.start;
    let root = Path::new("vol");
    let v = if index == 0 {
        Volume::format(root, request(1).session)?
    } else {
        resume(root, index as u64 * 2 + 1, &m)?
    };
    verify(&v, &m)?;
    for (i, &op) in round.ops.iter().enumerate() {
        eprintln!("round {index} op {i} {op:?}");
        let cut = (i + 1 == round.ops.len()).then_some(round.cut);
        execute(&v, &m, op, cut)?;
        predict(&mut m, op)?;
        assert_eq!(v.manifest()?, m);
    }
    ensure!(matches!(round.cut, Cut::Reap | Cut::Seal), "missed GC cut");
    Ok(fault::crash_now()?)
}

#[test]
fn random_history() -> Result<()> {
    if let Some(index) = runner::child_step()? {
        return child(index);
    }
    let seeds = match env::var("OPEN_VOLUME_SEED") {
        Ok(s) => vec![s.parse::<u64>()?],
        Err(_) => vec![23, 1771, 9517],
    };
    let rounds = env::var("OPEN_VOLUME_ROUNDS")
        .unwrap_or_else(|_| "6".into())
        .parse::<usize>()?;
    ensure!((1..=1000).contains(&rounds), "expected 1..=1000 rounds");
    for seed in seeds {
        ensure!(seed != 0, "use a nonzero seed");
        let mut r = Rng(seed);
        let mut m = Manifest::empty(request(1).session.volume);
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("vol");
        let mut moves = 0;
        for index in 0..rounds {
            let start = m.clone();
            let cut =
                [Cut::Copy, Cut::Swap, Cut::Reap, Cut::Seal][(index + (seed % 4) as usize) % 4];
            let mut ops = Vec::new();
            for i in 0..40 {
                let id = (index * 40 + i) as u64 * 4 + 1;
                let op = if i < 39 {
                    choose(&m, &mut r, id)
                } else {
                    match cut {
                        Cut::Seal => Op::Put(id, 2),
                        Cut::Reap => Op::Reap,
                        _ => Op::Move(m.allocations.keys().next().unwrap().issue, r.pick(8)),
                    }
                };
                if matches!(op, Op::Move(..)) {
                    moves += 1;
                }
                predict(&mut m, op)?;
                ops.push(op);
            }
            fs::write(
                dir.path().join("round"),
                bincode::serialize(&Round { start, ops, cut })?,
            )?;
            eprintln!("seed={seed} round={index} cut={cut:?}");
            runner::crash(&root, "tests::faults::model::random_history", index)
                .with_context(|| format!("seed {seed} round {index}"))?;
            let view = Volume::inspect(&root, m.volume)?;
            assert_eq!(view.observed, m);
            assert_eq!(view.interrupted_gc.is_some(), cut == Cut::Copy);
            let v = resume(&root, index as u64 * 2 + 2, &m)?;
            verify(&v, &m)?;
            v.reap()?;
            assert!(v.reap()?.is_empty());
            verify(&v, &m)?;
        }
        eprintln!(
            "model seed={seed} actions={} moves={moves} crashes={rounds}",
            rounds * 40
        );
    }
    Ok(())
}
