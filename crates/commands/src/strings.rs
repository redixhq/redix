use crate::operation::*;
use rr_kernel::{Args, OK, Reply as R};
use rr_keyspace::{Data, Entry};
fn deadline(mode: &str, x: i64, t: i64) -> Result<i64, R> {
    let base = if mode.ends_with("AT") { 0 } else { t };
    x.checked_mul(if mode.starts_with('P') { 1 } else { 1000 })
        .and_then(|n| n.checked_add(base))
        .ok_or_else(|| R::err(INT))
}
fn value_string(entry: Option<Entry>) -> Result<Vec<u8>, R> {
    match entry {
        None => Ok(vec![]),
        Some(Entry {
            data: Data::String(b),
            ..
        }) => Ok(b.to_vec()),
        _ => Err(R::err(WRONG)),
    }
}
fn write_string(s: &mut (impl Dataset + ?Sized), k: &[u8], b: Vec<u8>, deadline: Option<i64>) {
    s.put(
        k,
        Some(Entry::with_deadline(Data::String(b.into()), deadline)),
    )
}
/// Change the deadline of a key known to exist, without copying its value when
/// the dataset allows that.
fn set_deadline(s: &mut (impl Dataset + ?Sized), k: &[u8], deadline: Option<i64>) {
    if !s.edit_deadline(k, deadline)
        && let Some(mut entry) = s.get(k)
    {
        entry.deadline = deadline;
        s.put(k, Some(entry));
    }
}
pub fn run(name: &str, a: &Args, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<R, R> {
    let k = &a[0];
    if name == "SET" && a.len() == 2 {
        s.put(k, Some(Entry::new(Data::String(a[1].clone().into()))));
        return Ok(OK);
    }
    if matches!(name, "GET" | "STRLEN") {
        return match s.view(k).map(|entry| &entry.data) {
            Some(Data::String(value)) if name == "GET" => Ok(R::Bulk(value.to_vec())),
            Some(Data::String(value)) => Ok(R::number(value.len())),
            None if name == "GET" => Ok(R::Null),
            None => Ok(R::Int(0)),
            _ => Err(R::err(WRONG)),
        };
    }
    if name == "BITPOS" {
        let bit = num(&a[1])?;
        if bit != 0 && bit != 1 {
            return Err(R::err("ERR The bit argument must be 1 or 0."));
        }
        let start = a.get(2).map(|x| num(x)).transpose()?;
        let bits_mode = match a.get(4).map(|x| x.to_ascii_uppercase()).as_deref() {
            None | Some(b"BYTE") => false,
            Some(b"BIT") => true,
            _ => return Err(R::err(SYNTAX)),
        };
        let end = a.get(3).map(|x| num(x)).transpose()?;
        // Read through the borrowed view: BITPOS never writes, so cloning the
        // whole value here only costs an allocation and a copy.
        let b = match s.view(k) {
            None => return Ok(R::Int(if bit == 0 { 0 } else { -1 })),
            Some(Entry {
                data: Data::String(v),
                ..
            }) => v.as_slice(),
            Some(_) => return Err(R::err(WRONG)),
        };
        // Like Redis: start and end are inclusive, counted in bits in BIT mode.
        let len = b.len() as i64 * if bits_mode { 8 } else { 1 };
        let index = |i: i64| if i < 0 { (len + i).max(0) } else { i };
        let first = index(start.unwrap_or(0));
        let last = index(end.unwrap_or(len - 1)).min(len - 1);
        if first > last {
            return Ok(R::Int(-1));
        }
        let (first, last) = if bits_mode {
            (first, last)
        } else {
            (first * 8, last * 8 + 7)
        };
        let found = bitpos_scan(b, first, last, bit as u8);
        return Ok(R::Int(match found {
            Some(i) => i,
            // Without an end, the string counts as padded with 0 bits on the right.
            None if bit == 0 && end.is_none() => last + 1,
            None => -1,
        }));
    }
    let tb = s.time_bounds();
    let (now, latest) = tb.map_or((t, t), |b| (b.earliest_ms, b.latest_ms));
    let bounded = tb.is_some();
    let syntax = || R::err(SYNTAX);
    // These never touch the value itself, so they only borrow it.
    let ttl = s.view(k).map(|x| x.deadline);
    let (ttl, exists) = (ttl.flatten(), ttl.is_some());
    match name {
        "TTL" | "PTTL" | "EXPIRETIME" | "PEXPIRETIME" => {
            let Some(d) = ttl else {
                return Ok(R::Int(if exists { -1 } else { -2 }));
            };
            let relative = name.ends_with("TTL");
            let n = if relative {
                if bounded {
                    (d - latest).max(0)
                } else {
                    d - now
                }
            } else {
                d
            };
            return Ok(R::Int(if name.starts_with('P') {
                n
            } else if relative {
                if bounded {
                    n / 1000
                } else {
                    n.saturating_add(500) / 1000
                }
            } else {
                n / 1000
            }));
        }
        "PERSIST" => {
            if ttl.is_none() {
                return Ok(R::Int(0));
            }
            set_deadline(s, k, None);
            return Ok(R::Int(1));
        }
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" => {
            // Like Redis, flags combine (XX GT, XX LT) and are checked before the time.
            let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
            for flag in &a[2..] {
                match flag.to_ascii_uppercase().as_slice() {
                    b"NX" => nx = true,
                    b"XX" => xx = true,
                    b"GT" => gt = true,
                    b"LT" => lt = true,
                    _ => {
                        return Err(R::err(&format!(
                            "ERR Unsupported option {}",
                            String::from_utf8_lossy(flag)
                        )));
                    }
                }
            }
            if nx && (xx || gt || lt) {
                return Err(R::err(
                    "ERR NX and XX, GT or LT options at the same time are not compatible",
                ));
            }
            if gt && lt {
                return Err(R::err(
                    "ERR GT and LT options at the same time are not compatible",
                ));
            }
            let raw_ttl = num(&a[1])?;
            let relative = !name.ends_with("AT");
            let d = deadline(name, raw_ttl, latest)?;
            let condition = (!nx || ttl.is_none())
                && (!xx || ttl.is_some())
                && (!gt || ttl.is_some_and(|x| d > x))
                && (!lt || ttl.is_none_or(|x| d < x));
            if !condition || !exists {
                return Ok(R::Int(0));
            }
            if (relative && raw_ttl <= 0) || d < now {
                s.put(k, None);
            } else {
                set_deadline(s, k, Some(d));
            }
            return Ok(R::Int(1));
        }
        _ => {}
    }
    let old = s.get(k);
    match name {
        "DELEX" => {
            let pass = match &a[1..] {
                [] => true,
                [mode, expected]
                    if mode.eq_ignore_ascii_case(b"IFEQ") || mode.eq_ignore_ascii_case(b"IFNE") =>
                {
                    compare(old.as_ref(), expected, mode.eq_ignore_ascii_case(b"IFEQ"))?
                }
                _ => return Err(syntax()),
            };
            if exists && pass {
                s.put(k, None);
                return Ok(R::Int(1));
            }
            return Ok(R::Int(0));
        }
        "SET" | "GETSET" | "SETNX" | "PSETEX" | "SETEX" => {
            let mut cond = if name == "SETNX" { Some(false) } else { None };
            let mut condition = None;
            let mut get = name == "GETSET";
            let mut keep = false;
            let mut expire = None;
            let mut value = 1;
            let invalid = || {
                R::Error(format!(
                    "ERR invalid expire time in '{}' command",
                    name.to_lowercase()
                ))
            };
            if name.ends_with("EX") {
                value = 2;
                let n = num(&a[1])?;
                if n <= 0 {
                    return Err(invalid());
                }
                expire = Some(deadline(
                    if name == "SETEX" { "EX" } else { "PX" },
                    n,
                    latest,
                )?)
            }
            let mut tail = a.iter().skip(value + 1);
            while let Some(arg) = tail.next() {
                let mode = arg.to_ascii_uppercase();
                match mode.as_slice() {
                    b"NX" if condition.is_none() && cond != Some(true) => cond = Some(false),
                    b"XX" if condition.is_none() && cond != Some(false) => cond = Some(true),
                    b"IFEQ" | b"IFNE"
                        if s.compat_version().supports_8_12()
                            && cond.is_none()
                            && condition.is_none() =>
                    {
                        condition = Some((tail.next().ok_or_else(syntax)?, mode == b"IFEQ"));
                    }
                    b"GET" => get = true,
                    b"KEEPTTL" if expire.is_none() => keep = true,
                    b"EX" | b"PX" | b"EXAT" | b"PXAT" if expire.is_none() && !keep => {
                        let raw = tail.next().ok_or_else(syntax)?;
                        let raw_mode = match mode.as_slice() {
                            b"EX" => "EX",
                            b"PX" => "PX",
                            b"EXAT" => "EXAT",
                            _ => "PXAT",
                        };
                        let n = num(raw)?;
                        if n <= 0 {
                            return Err(invalid());
                        }
                        expire = Some(deadline(raw_mode, n, latest)?)
                    }
                    _ => return Err(syntax()),
                }
            }
            let pass = match condition {
                Some((expected, eq)) => compare(old.as_ref(), expected, eq)?,
                None => true,
            };
            let previous = if get {
                match old {
                    None => R::Null,
                    Some(Entry {
                        data: Data::String(v),
                        ..
                    }) => R::Bulk(v.to_vec()),
                    _ => return Err(R::err(WRONG)),
                }
            } else {
                R::Null
            };
            if !pass || cond.is_some_and(|x| x != exists) {
                return Ok(if name == "SETNX" { R::Int(0) } else { previous });
            }
            let v = Entry::with_deadline(
                Data::String(a[value].clone().into()),
                if keep { ttl } else { expire },
            );
            s.put(k, v.alive(now).then_some(v));
            return Ok(if get {
                previous
            } else if name == "SETNX" {
                R::Int(1)
            } else {
                OK
            });
        }
        _ => {}
    }
    if name == "INCRBYFLOAT" {
        let delta = float(&a[1])?;
        if !delta.is_finite() {
            return Err(R::err("ERR increment would produce NaN or Infinity"));
        }
        let b = value_string(old.clone())?;
        let n = if exists {
            let x = float(&b).map_err(|_| R::err("ERR value is not a valid float"))?;
            if !x.is_finite() {
                return Err(R::err("ERR value is not a finite float"));
            }
            x
        } else {
            0.0
        };
        let r = n + delta;
        if !r.is_finite() {
            return Err(R::err("ERR increment would produce NaN or Infinity"));
        }
        let out = format_float(r).into_bytes();
        write_string(s, k, out.clone(), ttl);
        return Ok(R::Bulk(out));
    }
    if name == "BITOP" {
        let op = a[0].to_ascii_uppercase();
        let dest = &a[1];
        let keys = &a[2..];
        if !matches!(op.as_slice(), b"AND" | b"OR" | b"XOR" | b"NOT") {
            return Err(R::err(SYNTAX));
        }
        if op == b"NOT" && keys.len() != 1 {
            return Err(R::err(
                "ERR BITOP NOT must be called with a single source key.",
            ));
        }
        let mut src = Vec::new();
        for key in keys {
            src.push(value_string(s.get(key))?);
        }
        let max = src.iter().map(Vec::len).max().unwrap_or(0);
        let mut out = vec![0u8; max];
        if op == b"NOT" {
            for (i, b) in src[0].iter().enumerate() {
                out[i] = !b;
            }
        } else {
            for (i, slot) in out.iter_mut().enumerate().take(max) {
                let mut v = *src[0].get(i).unwrap_or(&0);
                for b in &src[1..] {
                    let x = *b.get(i).unwrap_or(&0);
                    v = match op.as_slice() {
                        b"AND" => v & x,
                        b"OR" => v | x,
                        _ => v ^ x,
                    };
                }
                *slot = v;
            }
        }
        s.put(dest, Some(Entry::new(Data::String(out.into()))));
        return Ok(R::number(max));
    }
    if name == "BITFIELD" || name == "BITFIELD_RO" {
        return bitfield(name == "BITFIELD_RO", a, s);
    }
    let mut b = value_string(old)?;
    let reply = match name {
        "GETDEL" => {
            if !exists {
                return Ok(R::Null);
            }
            s.put(k, None);
            return Ok(R::Bulk(b));
        }
        "GETEX" => {
            let expire = match a.len() {
                1 => return Ok(if exists { R::Bulk(b) } else { R::Null }),
                2 if a[1].eq_ignore_ascii_case(b"PERSIST") => None,
                3 => {
                    let mode = a[1].to_ascii_uppercase();
                    if !matches!(mode.as_slice(), b"EX" | b"PX" | b"EXAT" | b"PXAT") {
                        return Err(syntax());
                    }
                    let n = num(&a[2])?;
                    if n <= 0 {
                        return Err(R::err("ERR invalid expire time in 'getex' command"));
                    }
                    Some(deadline(std::str::from_utf8(&mode).unwrap(), n, latest)?)
                }
                _ => return Err(syntax()),
            };
            if !exists {
                return Ok(R::Null);
            }
            if ttl.is_some() || expire.is_some() {
                let v = Entry::with_deadline(Data::String(b.clone().into()), expire);
                s.put(k, v.alive(now).then_some(v))
            }
            return Ok(R::Bulk(b));
        }
        "SETRANGE" => {
            let pos =
                usize::try_from(num(&a[1])?).map_err(|_| R::err("ERR offset is out of range"))?;
            if a[2].is_empty() {
                return Ok(R::number(b.len()));
            }
            let end = pos.checked_add(a[2].len()).ok_or_else(|| {
                R::err("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
            })?;
            if end > 512 << 20 {
                return Err(R::err(
                    "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
                ));
            }
            b.resize(end.max(b.len()), 0);
            b[pos..end].copy_from_slice(&a[2]);
            R::number(b.len())
        }
        "GETBIT" | "SETBIT" => {
            let off = rr_kernel::integer(&a[1])
                .and_then(|x| u32::try_from(x).ok())
                .ok_or_else(|| R::err("ERR bit offset is not an integer or out of range"))?
                as usize;
            let i = off / 8;
            let mask = 128 >> (off % 8);
            let r = R::Int((b.get(i).is_some_and(|x| x & mask != 0)) as i64);
            if name == "GETBIT" {
                return Ok(r);
            }
            let v = rr_kernel::integer(&a[2])
                .filter(|x| matches!(x, 0 | 1))
                .ok_or_else(|| R::err("ERR bit is not an integer or out of range"))?;
            b.resize(b.len().max(i + 1), 0);
            if v == 0 {
                b[i] &= !mask
            } else {
                b[i] |= mask
            }
            r
        }
        "BITCOUNT" => {
            let bits = a.len() == 4 && a[3].eq_ignore_ascii_case(b"BIT");
            if a.len() == 4 && !bits && !a[3].eq_ignore_ascii_case(b"BYTE") {
                return Err(syntax());
            }
            let len = b.len() * if bits { 8 } else { 1 };
            let range = if a.len() == 1 {
                0..len
            } else {
                span(len, num(&a[1])?, num(&a[2])?)
            };
            let count = if bits {
                range.filter(|i| b[i / 8] & (128 >> (i % 8)) != 0).count()
            } else {
                b[range].iter().map(|v| v.count_ones() as usize).sum()
            };
            return Ok(R::number(count));
        }
        "GETRANGE" | "SUBSTR" => {
            return Ok(R::Bulk(b[span(b.len(), num(&a[1])?, num(&a[2])?)].to_vec()));
        }
        "APPEND" => {
            if b.len() + a[1].len() > 512 << 20 {
                return Err(R::err(
                    "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
                ));
            }
            b.extend(&a[1]);
            R::number(b.len())
        }
        "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
            let n = if exists { num(&b)? } else { 0 };
            let delta = if a.len() == 1 { 1 } else { num(&a[1])? };
            let r = if name.starts_with('D') {
                n.checked_sub(delta)
            } else {
                n.checked_add(delta)
            }
            .ok_or_else(|| R::err("ERR increment or decrement would overflow"))?;
            b = r.to_string().into_bytes();
            R::Int(r)
        }
        _ => return Err(syntax()),
    };
    write_string(s, k, b, ttl);
    Ok(reply)
}
fn bitfield(ro: bool, a: &Args, s: &mut (impl Dataset + ?Sized)) -> Result<R, R> {
    let k = &a[0];
    let old = s.get(k);
    let ttl = old.as_ref().and_then(|x| x.deadline);
    let mut b = value_string(old)?;
    let mut out = vec![];
    let mut i = 1;
    let mut overflow = 0i8;
    let mut dirty = false;
    let invalid_type = || {
        R::err(
            "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.",
        )
    };
    while i < a.len() {
        let op = a[i].to_ascii_uppercase();
        i += 1;
        match op.as_slice() {
            b"OVERFLOW" => {
                let mode = a
                    .get(i)
                    .map(|x| x.to_ascii_uppercase())
                    .ok_or_else(|| R::err(SYNTAX))?;
                overflow = match mode.as_slice() {
                    b"WRAP" => 0,
                    b"SAT" => 1,
                    b"FAIL" => 2,
                    _ => return Err(R::err(SYNTAX)),
                };
                i += 1;
            }
            b"GET" | b"SET" | b"INCRBY" => {
                let ty = a
                    .get(i)
                    .map(|x| x.to_ascii_uppercase())
                    .ok_or_else(|| R::err(SYNTAX))?;
                let signed = match ty.first() {
                    Some(b'I') => true,
                    Some(b'U') => false,
                    _ => return Err(invalid_type()),
                };
                let bits = std::str::from_utf8(&ty[1..])
                    .ok()
                    .and_then(|x| x.parse::<u64>().ok())
                    .filter(|x| (1..=64).contains(x) && (signed || *x != 64))
                    .ok_or_else(invalid_type)? as usize;
                let off_tok = a.get(i + 1).ok_or_else(|| R::err(SYNTAX))?;
                let hash = off_tok.starts_with(b"#");
                let off_num = num(if hash { &off_tok[1..] } else { off_tok })?;
                if off_num < 0 {
                    return Err(R::err("ERR bit offset is not an integer or out of range"));
                }
                let off = (off_num as u128)
                    .checked_mul(if hash { bits as u128 } else { 1 })
                    .filter(|x| *x / 8 <= 512 << 20)
                    .ok_or_else(|| R::err("ERR bit offset is not an integer or out of range"))?
                    as usize;
                i += 2;
                if matches!(op.as_slice(), b"SET" | b"INCRBY") && ro {
                    return Err(R::err("ERR BITFIELD_RO only supports the GET subcommand"));
                }
                // Even OVERFLOW FAIL grows the target to cover the write.
                if op != b"GET" {
                    let end = (off + bits).div_ceil(8);
                    if end > b.len() {
                        b.resize(end, 0);
                        dirty = true;
                    }
                }
                let maxval: i128 = if bits == 64 {
                    i64::MAX as i128
                } else if signed {
                    (1i128 << (bits - 1)) - 1
                } else {
                    (1i128 << bits) - 1
                };
                let minval: i128 = if signed {
                    if bits == 64 {
                        i64::MIN as i128
                    } else {
                        -(1i128 << (bits - 1))
                    }
                } else {
                    0
                };
                let getval = |buf: &[u8]| -> i128 {
                    let mut v = 0i128;
                    for j in 0..bits {
                        let pos = off + j;
                        let bit = buf
                            .get(pos / 8)
                            .is_some_and(|x| x & (128 >> (pos % 8)) != 0)
                            as i128;
                        v = (v << 1) | bit;
                    }
                    if signed && bits < 64 && v >= (1i128 << (bits - 1)) {
                        v - (1i128 << bits)
                    } else if signed && bits == 64 && v >= (1i128 << 63) {
                        v - (1i128 << 64)
                    } else {
                        v
                    }
                };
                let setval = |buf: &mut Vec<u8>, v: i128| {
                    for j in 0..bits {
                        let pos = off + j;
                        let bit = ((v >> (bits - 1 - j)) & 1) != 0;
                        let idx = pos / 8;
                        let mask = 128 >> (pos % 8);
                        if bit {
                            buf[idx] |= mask
                        } else {
                            buf[idx] &= !mask
                        }
                    }
                };
                match op.as_slice() {
                    b"GET" => out.push(R::Int(getval(&b) as i64)),
                    b"SET" => {
                        let raw = num(a.get(i).ok_or_else(|| R::err(SYNTAX))?)? as i128;
                        let oldv = getval(&b);
                        let v = normalize(raw, minval, maxval, overflow);
                        if let Some(v) = v {
                            setval(&mut b, v);
                            dirty = true;
                            out.push(R::Int(oldv as i64));
                        } else {
                            out.push(R::Null);
                        }
                        i += 1;
                    }
                    _ => {
                        let inc = num(a.get(i).ok_or_else(|| R::err(SYNTAX))?)? as i128;
                        let oldv = getval(&b);
                        let target = oldv + inc;
                        match normalize(target, minval, maxval, overflow) {
                            Some(v) => {
                                setval(&mut b, v);
                                dirty = true;
                                out.push(R::Int(v as i64));
                            }
                            None => out.push(R::Null),
                        }
                        i += 1;
                    }
                }
            }
            _ => return Err(R::err(SYNTAX)),
        }
    }
    if dirty {
        write_string(s, k, b, ttl);
    }
    Ok(R::Array(out))
}
fn normalize(raw: i128, min: i128, max: i128, overflow: i8) -> Option<i128> {
    if raw > max || raw < min {
        match overflow {
            2 => None,
            1 => Some(if raw > max { max } else { min }),
            _ => {
                let span = max - min + 1;
                let mut v = (raw - min) % span;
                if v < 0 {
                    v += span;
                }
                Some(v + min)
            }
        }
    } else {
        Some(raw)
    }
}

/// First bit equal to `bit` inside one byte, limited to bits `lo..=hi`
/// (MSB first, 0 is the most significant bit).
fn bitpos_byte(byte: u8, base: i64, lo: u8, hi: u8, bit: u8) -> Option<i64> {
    let mask = (0xFFu8 >> lo) & (0xFFu8 << (7 - hi));
    let target = if bit == 1 { byte & mask } else { !byte & mask };
    (target != 0).then(|| base + target.leading_zeros() as i64)
}

/// First bit equal to `bit` in the inclusive bit range `first..=last`, in
/// MSB-first order. Both bounds are already clamped to the string. The head and
/// tail bytes are masked, whole 64-bit words that hold only the opposite bit are
/// skipped, and `leading_zeros` on the first candidate word (or its complement)
/// gives the exact offset inside it.
fn bitpos_scan(b: &[u8], first: i64, last: i64, bit: u8) -> Option<i64> {
    let skip = if bit == 1 { 0u64 } else { u64::MAX };
    let first_byte = (first >> 3) as usize;
    let last_byte = (last >> 3) as usize;
    if first_byte == last_byte {
        return bitpos_byte(
            b[first_byte],
            (first_byte as i64) << 3,
            (first & 7) as u8,
            (last & 7) as u8,
            bit,
        );
    }
    if let Some(pos) = bitpos_byte(
        b[first_byte],
        (first_byte as i64) << 3,
        (first & 7) as u8,
        7,
        bit,
    ) {
        return Some(pos);
    }
    let mut i = first_byte + 1;
    while i + 8 <= last_byte {
        let mut word = [0u8; 8];
        word.copy_from_slice(&b[i..i + 8]);
        let word = u64::from_be_bytes(word);
        if word != skip {
            let offset = if bit == 1 {
                word.leading_zeros()
            } else {
                (!word).leading_zeros()
            };
            return Some(((i as i64) << 3) + offset as i64);
        }
        i += 8;
    }
    while i < last_byte {
        if let Some(pos) = bitpos_byte(b[i], (i as i64) << 3, 0, 7, bit) {
            return Some(pos);
        }
        i += 1;
    }
    bitpos_byte(
        b[last_byte],
        (last_byte as i64) << 3,
        0,
        (last & 7) as u8,
        bit,
    )
}

fn compare(old: Option<&Entry>, expected: &[u8], eq: bool) -> Result<bool, R> {
    let matches = match old.map(|e| &e.data) {
        None => false,
        Some(Data::String(v)) => v.as_slice() == expected,
        _ => return Err(R::err(WRONG)),
    };
    Ok(matches == eq)
}
