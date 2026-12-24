use rr_kernel::{Args, OK, RedisCompat, Reply, TimeBounds, integer};
use rr_keyspace::{Bytes, Data, Entry};
mod flags;
mod keys;
pub trait Dataset {
    fn time_bounds(&self) -> Option<TimeBounds> {
        None
    }
    /// Borrow the visible version, including staged writes and deletions.
    fn view_db(&self, db: u8, k: &[u8]) -> Option<&Entry>;
    fn view(&self, k: &[u8]) -> Option<&Entry> {
        self.view_db(self.db(), k)
    }
    fn get_db(&mut self, db: u8, k: &[u8]) -> Option<Entry> {
        self.view_db(db, k).cloned()
    }
    fn put_db(&mut self, db: u8, k: &[u8], v: Option<Entry>);
    /// Borrow an existing value to change it in place, instead of copying it
    /// with `get` and storing the copy with `put`. Counts as a write.
    ///
    /// `None` means the caller must use `get` and `put`. Callers check types
    /// and arguments first, and must never leave a collection empty: a command
    /// that fails after this call cannot be undone.
    fn edit(&mut self, _k: &[u8]) -> Option<&mut Data> {
        None
    }
    /// Like [`Self::edit`], for the deadline. Returns whether it was changed.
    fn edit_deadline(&mut self, _k: &[u8], _deadline: Option<i64>) -> bool {
        false
    }
    fn keys(&mut self, all: bool) -> Vec<(u8, Bytes)>;
    fn remove_db_key(&mut self, db: u8, k: Bytes);
    fn db(&self) -> u8;
    fn set_db(&mut self, db: u8);
    fn spublish(&mut self, _channel: &[u8], _message: &[u8]) -> i64 {
        0
    }
    fn publish(&mut self, _channel: &[u8], _message: &[u8]) -> i64 {
        0
    }
    fn replica_mode(&self) -> bool {
        false
    }
    fn aof_enabled(&self) -> bool {
        false
    }
    fn wait_offset(&self) -> u64 {
        0
    }
    fn aof_offset(&self) -> u64 {
        0
    }
    fn replica_acks_at(&self, _offset: u64) -> usize {
        0
    }
    fn aof_replica_acks_at(&self, _offset: u64) -> usize {
        0
    }
    fn local_aof_synced_at(&self, _offset: u64) -> bool {
        false
    }
    fn compat_version(&self) -> RedisCompat {
        RedisCompat::V7_4_7
    }
    fn get(&mut self, k: &[u8]) -> Option<Entry> {
        let db = self.db();
        self.get_db(db, k)
    }
    fn put(&mut self, k: &[u8], v: Option<Entry>) {
        let db = self.db();
        self.put_db(db, k, v);
    }
}
pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub(crate) const WRONG: &str = WRONGTYPE;
pub(crate) const INT: &str = "ERR value is not an integer or out of range";
pub(crate) const SYNTAX: &str = "ERR syntax error";
pub(crate) fn num(b: &[u8]) -> Result<i64, Reply> {
    integer(b).ok_or_else(|| Reply::err(INT))
}
pub(crate) fn float(b: &[u8]) -> Result<f64, Reply> {
    let s = std::str::from_utf8(b).map_err(|_| Reply::err("ERR value is not a valid float"))?;
    match s.parse::<f64>() {
        Ok(x) if !x.is_nan() => Ok(x),
        _ => Err(Reply::err("ERR value is not a valid float")),
    }
}
pub(crate) fn format_float(x: f64) -> String {
    if x == 0.0 { "0".into() } else { x.to_string() }
}
pub(crate) fn span(len: usize, i: i64, j: i64) -> std::ops::Range<usize> {
    let l = len as i64;
    let norm = |n: i64| if n < 0 { n + l } else { n };
    let end = norm(j).saturating_add(1).clamp(0, l);
    norm(i).clamp(0, end) as usize..end as usize
}
pub(crate) fn glob(pattern: &[u8], text: &[u8]) -> bool {
    fn go(p: &[u8], t: &[u8], pi: usize, ti: usize, depth: usize) -> bool {
        if depth > 128 {
            return false;
        }
        if pi == p.len() {
            return ti == t.len();
        }
        match p[pi] {
            b'*' => {
                let mut next = pi + 1;
                while next < p.len() && p[next] == b'*' {
                    next += 1;
                }
                if next == p.len() {
                    return true;
                }
                for n in ti..=t.len() {
                    if go(p, t, next, n, depth + 1) {
                        return true;
                    }
                }
                false
            }
            b'?' => ti < t.len() && go(p, t, pi + 1, ti + 1, depth + 1),
            b'\\' if pi + 1 < p.len() => {
                ti < t.len() && p[pi + 1] == t[ti] && go(p, t, pi + 2, ti + 1, depth + 1)
            }
            b'[' => {
                if ti >= t.len() {
                    return false;
                }
                let mut j = pi + 1;
                let neg = j < p.len() && (p[j] == b'^' || p[j] == b'!');
                if neg {
                    j += 1;
                }
                let mut matched = false;
                let mut first = true;
                while j < p.len() && (first || p[j] != b']') {
                    first = false;
                    let mut start = p[j];
                    if j + 2 < p.len() && p[j + 1] == b'-' && p[j + 2] != b']' {
                        let end = p[j + 2];
                        if start <= t[ti] && t[ti] <= end || end <= t[ti] && t[ti] <= start {
                            matched = true;
                        }
                        j += 3;
                    } else {
                        if start == b'\\' && j + 1 < p.len() {
                            j += 1;
                            start = p[j];
                        }
                        if start == t[ti] {
                            matched = true;
                        }
                        j += 1;
                    }
                }
                if j >= p.len() || p[j] != b']' {
                    return t[ti] == b'[' && go(p, t, pi + 1, ti + 1, depth + 1);
                }
                matched != neg && go(p, t, j + 1, ti + 1, depth + 1)
            }
            c => ti < t.len() && c == t[ti] && go(p, t, pi + 1, ti + 1, depth + 1),
        }
    }
    go(pattern, text, 0, 0, 0)
}
pub(crate) fn parse_cursor(b: &[u8]) -> Result<usize, Reply> {
    integer(b)
        .filter(|x| *x >= 0)
        .and_then(|x| usize::try_from(x).ok())
        .ok_or_else(|| Reply::err("ERR invalid cursor"))
}
pub(crate) struct ScanOptions {
    pub pattern: Option<Vec<u8>>,
    pub count: usize,
    pub ty: Option<Vec<u8>>,
    pub novalues: bool,
}
pub(crate) fn scan_options(
    a: &[&[u8]],
    start: usize,
    allow_type: bool,
    allow_novalues: bool,
) -> Result<ScanOptions, Reply> {
    let mut pattern = None;
    let mut count = 10;
    let mut ty = None;
    let mut novalues = false;
    let mut i = start;
    while i < a.len() {
        let opt = a[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"MATCH" => {
                pattern = Some(a.get(i + 1).ok_or_else(|| Reply::err(SYNTAX))?.to_vec());
                i += 2;
            }
            b"COUNT" => {
                let n = num(a.get(i + 1).ok_or_else(|| Reply::err(SYNTAX))?)?;
                if n <= 0 {
                    return Err(Reply::err(SYNTAX));
                }
                count = usize::try_from(n).map_err(|_| Reply::err(SYNTAX))?;
                i += 2;
            }
            b"TYPE" if allow_type => {
                ty = Some(
                    a.get(i + 1)
                        .ok_or_else(|| Reply::err(SYNTAX))?
                        .to_ascii_lowercase(),
                );
                i += 2;
            }
            b"NOVALUES" if allow_novalues => {
                novalues = true;
                i += 1;
            }
            _ => return Err(Reply::err(SYNTAX)),
        }
    }
    Ok(ScanOptions {
        pattern,
        count,
        ty,
        novalues,
    })
}
pub(crate) fn scan_page<T>(items: Vec<T>, cursor: usize, count: usize) -> (Bytes, Vec<T>) {
    if cursor >= items.len() {
        return (b"0".to_vec(), vec![]);
    }
    let end = cursor.saturating_add(count).min(items.len());
    let next = if end >= items.len() {
        b"0".to_vec()
    } else {
        end.to_string().into_bytes()
    };
    let page = items.into_iter().skip(cursor).take(end - cursor).collect();
    (next, page)
}
fn list(v: Vec<&[u8]>) -> Option<Vec<&[u8]>> {
    Some(v)
}
pub use flags::script_forbidden;
pub use flags::{module_command_acl_keys, register_module_command, unregister_module_command};
pub fn unknown_command(name: &str, args: &Args) -> Reply {
    let mut suffix = String::new();
    for arg in args {
        if suffix.len() >= 128 {
            break;
        }
        let room = 128 - suffix.len();
        let text = String::from_utf8_lossy(arg);
        let clipped: String = text.chars().take(room).collect();
        suffix.push('\'');
        suffix.push_str(&clipped.replace(['\r', '\n'], " "));
        suffix.push_str("' ");
    }
    Reply::Error(format!(
        "ERR unknown command '{}', with args beginning with: {}",
        name.replace(['\r', '\n'], " "),
        suffix
    ))
}
pub struct Op {
    pub name: String,
    pub args: Args,
}
impl Op {
    pub fn parse(mut a: Args) -> Result<Self, Reply> {
        if a.is_empty() {
            return Err(Reply::err("ERR empty command"));
        }
        let raw = a.remove(0);
        let name = match String::from_utf8(raw) {
            Ok(mut text) => {
                if text.bytes().any(|b| b.is_ascii_lowercase()) {
                    text.make_ascii_uppercase();
                }
                text
            }
            Err(e) => String::from_utf8_lossy(e.as_bytes()).to_ascii_uppercase(),
        };
        let n = a.len();
        let valid = match name.as_str() {
            "PING" => n <= 1,
            "SELECT" => n == 1,
            "SWAPDB" => n == 2,
            "TIME" | "DBSIZE" | "UNWATCH" | "RANDOMKEY" => n == 0,
            "PUBLISH" | "SPUBLISH" => n == 2,
            "FLUSHDB" | "FLUSHALL" => n <= 1,
            "GET" | "GETDEL" | "INCR" | "DECR" | "STRLEN" | "TYPE" | "TTL" | "PTTL" | "PERSIST"
            | "EXPIRETIME" | "PEXPIRETIME" | "LLEN" | "HLEN" | "HGETALL" | "HKEYS" | "HVALS"
            | "SCARD" | "SMEMBERS" | "ZCARD" | "ECHO" | "DUMP" | "KEYS" | "XLEN" => n == 1,
            "SCAN" => n >= 1,
            "LPOP" | "RPOP" | "SPOP" | "SRANDMEMBER" | "ZPOPMIN" | "ZPOPMAX" => {
                (1..=2).contains(&n)
            }
            "HRANDFIELD" | "ZRANDMEMBER" => (1..=3).contains(&n),
            "GETSET" | "SETNX" | "INCRBY" | "DECRBY" | "INCRBYFLOAT" | "APPEND" | "RENAME"
            | "RENAMENX" | "HGET" | "HEXISTS" | "HSTRLEN" | "SISMEMBER" | "LINDEX" | "ZSCORE"
            | "RPOPLPUSH" | "MOVE" | "OBJECT" | "GETBIT" => n == 2,
            "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" => (2..=3).contains(&n),
            "GETRANGE" | "SUBSTR" | "SETEX" | "PSETEX" | "SETBIT" | "SETRANGE" | "HINCRBY"
            | "HINCRBYFLOAT" | "HSETNX" | "LRANGE" | "LTRIM" | "LSET" | "LREM" | "SMOVE"
            | "ZCOUNT" | "ZLEXCOUNT" | "ZREMRANGEBYRANK" | "ZREMRANGEBYSCORE"
            | "ZREMRANGEBYLEX" | "ZINCRBY" => n == 3,
            "XACK" => n >= 3,
            "WAIT" => n == 2,
            "WAITAOF" => n == 3,
            "HEXPIRE" | "HPEXPIRE" | "HEXPIREAT" | "HPEXPIREAT" => n >= 5,
            "HTTL" | "HPTTL" | "HEXPIRETIME" | "HPEXPIRETIME" | "HPERSIST" => n >= 4,
            "HSETEX" | "HGETEX" | "HGETDEL" => n >= 1,
            "XACKDEL" | "XDELEX" | "XNACK" | "XCFGSET" => n >= 1,
            "BITCOUNT" => matches!(n, 1 | 3 | 4),
            "BITPOS" => (2..=5).contains(&n),
            "BITOP" => n >= 3,
            "BITFIELD" | "BITFIELD_RO" => n >= 1,
            "GETEX" => (1..=3).contains(&n),
            "SADDEX" | "SPERSIST" | "STTL" | "SPTTL" | "SEXPIRETIME" | "SPEXPIRETIME" => n >= 4,
            "SEXPIRE" | "SPEXPIRE" | "SEXPIREAT" | "SPEXPIREAT" => n >= 5,
            "ARCOUNT" | "ARLEN" | "ARNEXT" => n == 1,
            "ARINFO" => n >= 1,
            "ARGET" | "ARSEEK" => n == 2,
            "ARINSERT" | "ARDEL" | "ARMGET" | "ARLASTITEMS" => n >= 2,
            "ARGETRANGE" => n == 3,
            "ARSET" | "ARMSET" | "ARRING" | "ARSCAN" | "ARDELRANGE" => n >= 3,
            "AROP" => n >= 4,
            "ARGREP" => n >= 5,
            "LMOVEM" | "BZMOVE" => n >= 4,
            "BLMOVEM" | "ZMOVEMEMBER" => n >= 5,
            "ZMOVE" => n >= 3,
            "DELEX" | "INCREX" => n >= 1,
            "MSETEX" | "BITRANGEINTARRAY" => n >= 3,
            "SET" => n >= 2,
            "MSET" | "MSETNX" => n >= 2 && n.is_multiple_of(2),
            "HSET" | "HMSET" => n >= 3 && n % 2 == 1,
            "ZADD" => n >= 3,
            "DEL" | "UNLINK" | "EXISTS" | "TOUCH" | "MGET" => n >= 1,
            "HMGET" | "HDEL" | "SADD" | "SREM" | "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX"
            | "ZREM" | "ZMSCORE" | "SMISMEMBER" | "HSCAN" | "ZSCAN" | "SSCAN" => n >= 2,
            "SDIFF" | "SINTER" | "SUNION" => n >= 1,
            "SDIFFSTORE" | "SINTERSTORE" | "SUNIONSTORE" => n >= 2,
            "SINTERCARD" | "SUNIONCARD" | "SDIFFCARD" | "ZUNION" | "ZINTER" | "ZDIFF"
            | "ZINTERCARD" => n >= 2,
            "ZUNIONSTORE" | "ZINTERSTORE" | "ZDIFFSTORE" => n >= 3,
            "COPY" => n >= 2,
            "MEMORY" => n >= 2,
            "SORT" | "SORT_RO" => n >= 1,
            "GEOADD" => n >= 4,
            "GEOPOS" | "GEOHASH" => n >= 1,
            "GEOSEARCH" | "GEOSEARCHSTORE" => n >= 2,
            "GEODIST" => (3..=4).contains(&n),
            "GEORADIUS" => n >= 5,
            "GEORADIUSBYMEMBER" | "GEORADIUS_RO" | "GEORADIUSBYMEMBER_RO" => n >= 4,
            "PFADD" => n >= 1,
            "PFCOUNT" => n >= 1,
            "PFMERGE" => n >= 1,
            "RESTORE" => n >= 3,
            "LINSERT" => n == 4,
            "LPOS" => n >= 2,
            "LMOVE" => n == 4,
            "LMPOP" => n >= 3,
            "BLPOP" | "BRPOP" => n >= 2,
            "BLMOVE" => n == 5,
            "BRPOPLPUSH" => n == 3,
            "BLMPOP" => n >= 4,
            "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE" | "ZREVRANGEBYSCORE" | "ZRANGEBYLEX"
            | "ZREVRANGEBYLEX" => n >= 3,
            "ZRANGESTORE" => n >= 4,
            "ZRANK" | "ZREVRANK" => (2..=3).contains(&n),
            "BZPOPMIN" | "BZPOPMAX" => n >= 2,
            "BZMPOP" => n >= 4,
            "ZMPOP" => n >= 3,
            "LCS" => n >= 2,
            "XADD" => n >= 4,
            "XRANGE" | "XREVRANGE" | "XTRIM" => n >= 3,
            "XDEL" => n >= 2,
            "XREAD" | "XGROUP" | "XREADGROUP" | "XPENDING" | "XINFO" => n >= 1,
            "XCLAIM" | "XAUTOCLAIM" => n >= 4,
            "XSETID" => n >= 2,
            "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" => n >= 2,
            "FCALL" | "FCALL_RO" => n >= 2,
            _ => return Err(unknown_command(&name, &a)),
        };
        if !valid {
            return Err(Reply::Error(format!(
                "ERR wrong number of arguments for '{}' command",
                name.to_ascii_lowercase()
            )));
        }
        Ok(Self { name, args: a })
    }
    pub fn run(&self, s: &mut (impl Dataset + ?Sized), t: i64) -> Reply {
        self.execute(s, t).unwrap_or_else(|e| e)
    }
    fn execute(&self, s: &mut (impl Dataset + ?Sized), t: i64) -> Result<Reply, Reply> {
        let a = &self.args;
        let name = self.name.as_str();
        match name {
            "STTL" | "SPTTL" | "SEXPIRETIME" | "SPEXPIRETIME" => {
                return super::set_expire::read(name, a, s, t);
            }
            "SADDEX" | "SPERSIST" | "SEXPIRE" | "SPEXPIRE" | "SEXPIREAT" | "SPEXPIREAT" => {
                return super::set_expire::update(name, a, s, t);
            }
            "LMOVEM" | "BLMOVEM" => return super::list::move_many(a, name == "BLMOVEM", s),
            "ZMOVE" | "BZMOVE" | "ZMOVEMEMBER" => return super::zset::move_members(name, a, s),
            "MSETEX" => return super::string_extensions::msetex(a, s, t),
            "ARLEN" | "ARCOUNT" | "ARNEXT" | "ARINFO" | "ARGET" | "ARSEEK" | "ARINSERT"
            | "ARDEL" | "ARMGET" | "ARLASTITEMS" | "ARGETRANGE" | "ARSET" | "ARMSET" | "ARRING"
            | "ARSCAN" | "ARDELRANGE" | "AROP" | "ARGREP" => return super::array::run(name, a, s),
            "BITRANGEINTARRAY" => return super::string_extensions::bits(a, s),
            "INCREX" => return super::string_extensions::increx(a, s, t),
            _ => {}
        }
        if matches!(
            name,
            "GEOADD"
                | "GEOSEARCHSTORE"
                | "GEOPOS"
                | "GEOHASH"
                | "GEODIST"
                | "GEOSEARCH"
                | "GEORADIUS"
                | "GEORADIUSBYMEMBER"
                | "GEORADIUS_RO"
                | "GEORADIUSBYMEMBER_RO"
        ) {
            return super::geo::run(name, a, s);
        }
        if name == "LCS" {
            return super::lcs::run(a, s);
        }
        if matches!(name, "PFADD" | "PFCOUNT" | "PFMERGE") {
            return super::hll::run(name, a, s);
        }
        if matches!(
            name,
            "WAIT"
                | "WAITAOF"
                | "BLPOP"
                | "BRPOP"
                | "BLMOVE"
                | "BRPOPLPUSH"
                | "BLMPOP"
                | "BZPOPMIN"
                | "BZPOPMAX"
                | "BZMPOP"
                | "ZMPOP"
        ) {
            return super::blocking::run(name, a, s, t);
        }
        if matches!(
            name,
            "GET"
                | "SET"
                | "DELEX"
                | "GETSET"
                | "SETNX"
                | "SETEX"
                | "PSETEX"
                | "GETDEL"
                | "GETEX"
                | "TTL"
                | "PTTL"
                | "EXPIRETIME"
                | "PEXPIRETIME"
                | "PERSIST"
                | "EXPIRE"
                | "PEXPIRE"
                | "EXPIREAT"
                | "PEXPIREAT"
                | "STRLEN"
                | "GETRANGE"
                | "SUBSTR"
                | "SETRANGE"
                | "APPEND"
                | "INCR"
                | "DECR"
                | "INCRBY"
                | "DECRBY"
                | "INCRBYFLOAT"
                | "GETBIT"
                | "SETBIT"
                | "BITCOUNT"
                | "BITPOS"
                | "BITOP"
                | "BITFIELD"
                | "BITFIELD_RO"
        ) {
            return super::strings::run(name, a, s, t);
        }
        if matches!(
            name,
            "HSET"
                | "HMSET"
                | "HSETNX"
                | "HGET"
                | "HMGET"
                | "HGETALL"
                | "HKEYS"
                | "HVALS"
                | "HLEN"
                | "HSTRLEN"
                | "HEXISTS"
                | "HDEL"
                | "HINCRBY"
                | "HINCRBYFLOAT"
                | "HRANDFIELD"
                | "HSCAN"
                | "HEXPIRE"
                | "HPEXPIRE"
                | "HEXPIREAT"
                | "HPEXPIREAT"
                | "HTTL"
                | "HPTTL"
                | "HEXPIRETIME"
                | "HPEXPIRETIME"
                | "HPERSIST"
                | "HSETEX"
                | "HGETEX"
                | "HGETDEL"
        ) {
            return super::hash::run(name, a, s, t);
        }
        if matches!(
            name,
            "LLEN"
                | "LPOP"
                | "RPOP"
                | "LPUSH"
                | "RPUSH"
                | "LPUSHX"
                | "RPUSHX"
                | "LRANGE"
                | "LTRIM"
                | "LSET"
                | "LINDEX"
                | "LINSERT"
                | "LREM"
                | "LPOS"
                | "LMOVE"
                | "RPOPLPUSH"
                | "LMPOP"
        ) {
            return super::list::run(name, a, s);
        }
        if matches!(
            name,
            "SCARD"
                | "SMEMBERS"
                | "SISMEMBER"
                | "SMISMEMBER"
                | "SADD"
                | "SREM"
                | "SPOP"
                | "SRANDMEMBER"
                | "SMOVE"
                | "SDIFF"
                | "SINTER"
                | "SUNION"
                | "SDIFFSTORE"
                | "SINTERSTORE"
                | "SUNIONSTORE"
                | "SINTERCARD"
                | "SUNIONCARD"
                | "SDIFFCARD"
                | "SSCAN"
        ) {
            return super::set::run(name, a, s, t);
        }
        if matches!(
            name,
            "ZCARD"
                | "ZSCORE"
                | "ZMSCORE"
                | "ZADD"
                | "ZREM"
                | "ZRANGE"
                | "ZREVRANGE"
                | "ZRANGEBYSCORE"
                | "ZREVRANGEBYSCORE"
                | "ZRANGEBYLEX"
                | "ZREVRANGEBYLEX"
                | "ZRANGESTORE"
                | "ZINCRBY"
                | "ZRANK"
                | "ZREVRANK"
                | "ZCOUNT"
                | "ZLEXCOUNT"
                | "ZREMRANGEBYRANK"
                | "ZREMRANGEBYSCORE"
                | "ZREMRANGEBYLEX"
                | "ZPOPMIN"
                | "ZPOPMAX"
                | "ZUNION"
                | "ZINTER"
                | "ZDIFF"
                | "ZUNIONSTORE"
                | "ZINTERSTORE"
                | "ZDIFFSTORE"
                | "ZINTERCARD"
                | "ZRANDMEMBER"
                | "ZSCAN"
        ) {
            return super::zset::run(name, a, s, t);
        }
        if matches!(
            name,
            "XADD"
                | "XLEN"
                | "XRANGE"
                | "XREVRANGE"
                | "XDEL"
                | "XTRIM"
                | "XREAD"
                | "XGROUP"
                | "XREADGROUP"
                | "XACK"
                | "XACKDEL"
                | "XDELEX"
                | "XNACK"
                | "XCFGSET"
                | "XPENDING"
                | "XCLAIM"
                | "XAUTOCLAIM"
                | "XINFO"
                | "XSETID"
        ) {
            return super::stream::run(name, a, s, t);
        }
        Ok(match name {
            "SELECT" => {
                if let Some(d) = integer(&a[0]).filter(|d| (0..16).contains(d)) {
                    s.set_db(d as u8);
                    OK
                } else {
                    Reply::err("ERR DB index is out of range")
                }
            }
            "UNWATCH" => Reply::err("ERR command is not allowed from script"),
            "PING" => a
                .first()
                .cloned()
                .map_or(Reply::Status("PONG"), Reply::Bulk),
            "ECHO" => Reply::Bulk(a[0].clone()),
            "TIME" => {
                let time = s.time_bounds().map_or(t, |b| b.earliest_ms);
                Reply::Array(vec![
                    Reply::bulk((time / 1000).to_string()),
                    Reply::bulk(((time % 1000) * 1000).to_string()),
                ])
            }
            "DBSIZE" => Reply::number(s.keys(false).len()),
            "FLUSHDB" | "FLUSHALL" => {
                if a.first().is_some_and(|x| {
                    !x.eq_ignore_ascii_case(b"SYNC") && !x.eq_ignore_ascii_case(b"ASYNC")
                }) {
                    return Err(Reply::err(SYNTAX));
                }
                for (db, k) in s.keys(name == "FLUSHALL") {
                    s.remove_db_key(db, k)
                }
                OK
            }
            "TYPE" => Reply::Status(match s.view(&a[0]).map(|e| &e.data) {
                None => "none",
                Some(Data::String(_)) => "string",
                Some(Data::Hash(_)) => "hash",
                Some(Data::List(_)) => "list",
                Some(Data::Set(_)) => "set",
                Some(Data::Zset(_)) => "zset",
                Some(Data::Stream(_)) => "stream",
                Some(Data::Array(_)) => "array",
                Some(Data::Gcra(_)) => "gcra",
                Some(Data::Bitmap { .. }) => "bitmap",
                Some(Data::Module { .. }) => "module",
            }),
            "EXISTS" | "TOUCH" => Reply::number(a.iter().filter(|k| s.view(k).is_some()).count()),
            "DEL" | "UNLINK" => {
                let mut n = 0;
                for k in a {
                    if s.view(k).is_some() {
                        s.put(k, None);
                        n += 1
                    }
                }
                Reply::Int(n)
            }
            "KEYS" => {
                let pattern = &a[0];
                let mut keys = s
                    .keys(false)
                    .into_iter()
                    .map(|(_, k)| k)
                    .filter(|k| glob(pattern, k))
                    .collect::<Vec<_>>();
                keys.sort();
                Reply::Array(keys.into_iter().map(Reply::Bulk).collect())
            }
            "SCAN" => super::generic::scan_keys(s, a)?,
            "RANDOMKEY" => match s.keys(false).into_iter().next() {
                Some((_, k)) => Reply::Bulk(k),
                None => Reply::Null,
            },
            "RENAME" | "RENAMENX" => {
                let k1 = &a[0];
                let k2 = &a[1];
                let v = s.get(k1).ok_or_else(|| Reply::err("ERR no such key"))?;
                if name == "RENAMENX" && s.view(k2).is_some() {
                    return Ok(Reply::Int(0));
                }
                if k1 != k2 {
                    s.put(k1, None);
                    s.put(k2, Some(v))
                }
                if name == "RENAME" { OK } else { Reply::Int(1) }
            }
            "COPY" => super::generic::copy(s, a)?,
            "MOVE" => super::generic::mv(s, a)?,
            "SWAPDB" => super::generic::swapdb(s, a)?,
            "OBJECT" => super::generic::object(s, a)?,
            "MEMORY" => super::generic::memory(s, a)?,
            "SORT" | "SORT_RO" => super::generic::sort(s, a, t, name == "SORT_RO")?,
            "DUMP" => super::generic::dump(s, a)?,
            "RESTORE" => super::generic::restore(s, a, t)?,
            "MGET" => Reply::Array(
                a.iter()
                    .map(|k| match s.view(k) {
                        Some(Entry {
                            data: Data::String(v),
                            ..
                        }) => Reply::Bulk(v.to_vec()),
                        _ => Reply::Null,
                    })
                    .collect(),
            ),
            "MSET" | "MSETNX" => {
                if name == "MSETNX" && a.iter().step_by(2).any(|k| s.view(k).is_some()) {
                    return Ok(Reply::Int(0));
                }
                for kv in a.chunks_exact(2) {
                    s.put(&kv[0], Some(Entry::new(Data::String(kv[1].clone().into()))))
                }
                if name == "MSET" { OK } else { Reply::Int(1) }
            }
            "SPUBLISH" => Reply::Int(s.spublish(&a[0], &a[1])),
            "PUBLISH" => Reply::Int(s.publish(&a[0], &a[1])),
            "EVAL" | "EVAL_RO" | "EVALSHA" | "EVALSHA_RO" => Reply::err("ERR recursive evaluation"),
            _ => return Err(Reply::err("ERR unhandled command")),
        })
    }
}
