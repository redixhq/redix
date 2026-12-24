use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R};
use rr_keyspace::{Data, Entry};
const MAGIC: &[u8] = b"RRHL1";
const REGS: usize = 1 << 14;
fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51afd7ed558ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ceb9fe1a85ec53);
    x ^ x >> 33
}
fn load(s: &mut (impl Dataset + ?Sized), k: &[u8]) -> Result<(Vec<u8>, Option<i64>, bool), R> {
    match s.get(k) {
        None => Ok((vec![0; REGS], None, false)),
        Some(Entry {
            data: Data::String(b),
            deadline,
            ..
        }) => {
            if b.len() != MAGIC.len() + REGS || !b.starts_with(MAGIC) {
                return Err(R::err(
                    "WRONGTYPE Key is not a valid HyperLogLog string value.",
                ));
            }
            Ok((b[MAGIC.len()..].to_vec(), deadline, true))
        }
        _ => Err(R::err(WRONG)),
    }
}
fn save(s: &mut (impl Dataset + ?Sized), k: &[u8], regs: Vec<u8>, d: Option<i64>) {
    let mut b = MAGIC.to_vec();
    b.extend_from_slice(&regs);
    s.put(k, Some(Entry::with_deadline(Data::String(b.into()), d)));
}
fn add(regs: &mut [u8], elem: &[u8]) -> bool {
    let h = mix(fnv(elem));
    let idx = (h & (REGS as u64 - 1)) as usize;
    let w = h >> 14;
    let rank = if w == 0 {
        51
    } else {
        (w.leading_zeros() as u8).min(50) + 1
    };
    let rank = rank.min(63);
    if rank > regs[idx] {
        regs[idx] = rank;
        true
    } else {
        false
    }
}
fn fnv(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}
fn estimate(regs: &[u8]) -> u64 {
    let m = REGS as f64;
    let alpha = 0.7213 / (1.0 + 1.079 / m);
    let mut sum = 0.0;
    let mut zeros = 0;
    for &r in regs {
        if r == 0 {
            zeros += 1;
        }
        sum += 2f64.powi(-(r as i32));
    }
    let est = alpha * m * m / sum;
    if est <= 2.5 * m && zeros > 0 {
        (m * (m / zeros as f64).ln()).round() as u64
    } else {
        est.round() as u64
    }
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    match name {
        "PFADD" => {
            let (mut regs, d, existed) = load(s, &a[0])?;
            // Creating the key counts as a change, with or without elements.
            let mut changed = !existed;
            for e in &a[1..] {
                changed |= add(&mut regs, e);
            }
            if changed {
                save(s, &a[0], regs, d);
            }
            Ok(R::Int(changed as i64))
        }
        "PFCOUNT" => {
            let mut merged = vec![0u8; REGS];
            for k in a {
                let (regs, _, _) = load(s, k)?;
                for (i, v) in regs.iter().enumerate() {
                    if *v > merged[i] {
                        merged[i] = *v;
                    }
                }
            }
            Ok(R::Int(estimate(&merged) as i64))
        }
        "PFMERGE" => {
            let (mut merged, d, _) = load(s, &a[0])?;
            for k in &a[1..] {
                let (regs, _, _) = load(s, k)?;
                for (i, v) in regs.iter().enumerate() {
                    if *v > merged[i] {
                        merged[i] = *v;
                    }
                }
            }
            save(s, &a[0], merged, d);
            Ok(OK)
        }
        _ => Err(R::err(SYNTAX)),
    }
}
