//! Zset set-operation, random access and scan helpers.
use super::*;

pub(super) fn zset_ops(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let store = name.ends_with("STORE");
    let op = if name.starts_with("ZUNION") {
        "UNION"
    } else if name.starts_with("ZINTER") {
        "INTER"
    } else {
        "DIFF"
    };
    let (dest, num_idx) = if store { (Some(&a[0]), 1) } else { (None, 0) };
    let numkeys = num(&a[num_idx])?;
    if numkeys <= 0 {
        return Err(R::err(
            "ERR at least 1 input key is needed for this command",
        ));
    }
    let n = usize::try_from(numkeys).map_err(|_| R::err(INT))?;
    let key_start = num_idx + 1;
    if key_start + n > a.len() {
        return Err(R::err(SYNTAX));
    }
    let keys = &a[key_start..key_start + n];
    let mut weights = vec![1.0; n];
    let mut aggregate = "SUM";
    let mut withscores = false;
    let mut i = key_start + n;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"WEIGHTS" if op != "DIFF" => {
                if i + 1 + n > a.len() {
                    return Err(R::err(SYNTAX));
                }
                for (j, w) in a[i + 1..i + 1 + n].iter().enumerate() {
                    weights[j] = float(w).map_err(|_| R::err("ERR weight value is not a float"))?;
                }
                i += 1 + n;
            }
            b"AGGREGATE" if op != "DIFF" => {
                let agg = a
                    .get(i + 1)
                    .ok_or_else(|| R::err(SYNTAX))?
                    .to_ascii_uppercase();
                match agg.as_slice() {
                    b"SUM" => aggregate = "SUM",
                    b"MIN" => aggregate = "MIN",
                    b"MAX" => aggregate = "MAX",
                    _ => return Err(R::err(SYNTAX)),
                }
                i += 2;
            }
            b"WITHSCORES" if !store => {
                withscores = true;
                i += 1;
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    let mut inputs = Vec::with_capacity(n);
    for k in keys {
        inputs.push(load_any_z(s, k)?);
    }
    let mut result: Z = BTreeMap::new();
    let combine = |a: f64, b: f64, aggregate: &str| -> Result<f64, R> {
        let v = match aggregate {
            "MIN" => a.min(b),
            "MAX" => a.max(b),
            _ => a + b,
        };
        if v.is_nan() {
            return Err(R::err("ERR resulting score is not a number (NaN)"));
        }
        Ok(v)
    };
    match op {
        "UNION" => {
            for (idx, input) in inputs.iter().enumerate() {
                for (member, score) in input {
                    let weighted = score * weights[idx];
                    if weighted.is_nan() {
                        return Err(R::err("ERR resulting score is not a number (NaN)"));
                    }
                    if let Some(old) = result.get(member).copied() {
                        let v = combine(old, weighted, aggregate)?;
                        result.insert(member.clone(), v);
                    } else {
                        result.insert(member.clone(), weighted);
                    }
                }
            }
        }
        "INTER" => {
            if let Some(first) = inputs.first() {
                for (member, score) in first {
                    let weighted = score * weights[0];
                    if weighted.is_nan() {
                        return Err(R::err("ERR resulting score is not a number (NaN)"));
                    }
                    let mut acc = weighted;
                    let mut ok = true;
                    for (idx, input) in inputs.iter().enumerate().skip(1) {
                        let Some(s2) = input.get(member) else {
                            ok = false;
                            break;
                        };
                        let w2 = s2 * weights[idx];
                        acc = combine(acc, w2, aggregate)?;
                    }
                    if ok {
                        result.insert(member.clone(), acc);
                    }
                }
            }
        }
        _ => {
            if let Some(first) = inputs.first() {
                for (member, score) in first {
                    if inputs.iter().skip(1).all(|m| !m.contains_key(member)) {
                        result.insert(member.clone(), *score);
                    }
                }
            }
        }
    }
    if let Some(dest) = dest {
        let len = result.len();
        save(s, dest, result, None);
        Ok(R::number(len))
    } else if withscores {
        let list = sorted(&result, false);
        Ok(range_reply(list, true))
    } else {
        let list = sorted(&result, false);
        Ok(range_reply(list, false))
    }
}
pub(super) fn zintercard(a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let numkeys = num(&a[0])?;
    if numkeys <= 0 {
        return Err(R::err(
            "ERR at least 1 input key is needed for this command",
        ));
    }
    let n = usize::try_from(numkeys).map_err(|_| R::err(INT))?;
    if 1 + n > a.len() {
        return Err(R::err(SYNTAX));
    }
    let mut limit = 0usize;
    let rest = &a[1 + n..];
    if !rest.is_empty() {
        if rest.len() != 2 || !rest[0].eq_ignore_ascii_case(b"LIMIT") {
            return Err(R::err(SYNTAX));
        }
        let l = num(&rest[1])?;
        if l < 0 {
            return Err(R::err("ERR LIMIT can't be negative"));
        }
        limit = usize::try_from(l).map_err(|_| R::err(INT))?;
    }
    let keys = &a[1..1 + n];
    let mut inputs = vec![];
    for k in keys {
        inputs.push(load_any_z(s, k)?);
    }
    let mut count = 0usize;
    if let Some(first) = inputs.first() {
        for member in first.keys() {
            if inputs.iter().skip(1).all(|m| m.contains_key(member)) {
                count += 1;
                if limit > 0 && count >= limit {
                    break;
                }
            }
        }
    }
    Ok(R::number(count))
}
pub(super) fn zrandmember(a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let empty = Z::new();
    let m = view_z(s, &a[0], &empty)?;
    if a.len() == 1 {
        if m.is_empty() {
            return Ok(R::Null);
        }
        let idx = (t.unsigned_abs() as usize) % m.len();
        return Ok(R::Bulk(m.keys().nth(idx).unwrap().clone()));
    }
    let count = num(&a[1])?;
    let withscores = if a.len() == 3 {
        if !a[2].eq_ignore_ascii_case(b"WITHSCORES") {
            return Err(R::err(SYNTAX));
        }
        true
    } else {
        false
    };
    if count == 0 || m.is_empty() {
        return Ok(if withscores {
            R::Scored(vec![])
        } else {
            R::Array(vec![])
        });
    }
    let items: Vec<(&Vec<u8>, f64)> = m.iter().map(|(k, v)| (k, *v)).collect();
    let len = items.len();
    let start = (t.unsigned_abs() as usize) % len;
    let mut picked = vec![];
    if count > 0 {
        let take = (count as usize).min(len);
        picked.reserve(take);
        for i in 0..take {
            let (k, v) = items[(start + i) % len];
            picked.push((k.clone(), v));
        }
    } else {
        let total = usize::try_from(count.unsigned_abs()).map_err(|_| R::err(INT))?;
        if total > 16 << 20 {
            return Err(R::err("ERR count is out of range"));
        }
        picked.reserve(total);
        for i in 0..total {
            let (k, v) = items[(start + i) % len];
            picked.push((k.clone(), v));
        }
    }
    if withscores {
        let mut out = vec![];
        for (k, v) in picked {
            out.push(R::Bulk(k));
            out.push(R::Double(v));
        }
        Ok(R::Scored(out))
    } else {
        Ok(R::Array(
            picked.into_iter().map(|(k, _)| R::Bulk(k)).collect(),
        ))
    }
}
pub(super) fn zscan(a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let cursor = parse_cursor(&a[1])?;
    let refs: Vec<&[u8]> = a.iter().map(Vec::as_slice).collect();
    let opts = scan_options(&refs, 2, false, false)?;
    let (pattern, count) = (opts.pattern, opts.count);
    let empty = Z::new();
    let m = view_z(s, &a[0], &empty)?;
    let items: Vec<(&Vec<u8>, f64)> = m
        .iter()
        .filter(|(k, _)| pattern.as_ref().is_none_or(|p| glob(p, k)))
        .map(|(k, v)| (k, *v))
        .collect();
    let (next, page) = scan_page(items, cursor, count);
    let mut out = vec![];
    for (k, v) in page {
        out.push(R::Bulk(k.clone()));
        out.push(R::Double(v));
    }
    Ok(R::Array(vec![R::Bulk(next), R::Array(out)]))
}
#[allow(dead_code)]
fn unused_double(x: f64) -> String {
    double(x)
}
