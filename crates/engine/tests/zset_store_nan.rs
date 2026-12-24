use rr_commands::Op;
use rr_engine::Engine;
use rr_kernel::Reply::{self, *};

fn op(line: &str) -> Op {
    Op::parse(
        line.split_whitespace()
            .map(|s| s.as_bytes().to_vec())
            .collect(),
    )
    .unwrap()
}

fn last(line: &str) -> Reply {
    let engine = Engine::open(1, None).unwrap();
    let mut conn = engine.connect(1);
    let mut reply = Int(0);
    for cmd in line.split(" ;; ") {
        reply = conn.execute(0, vec![op(cmd)], false);
    }
    reply
}

#[test]
fn a_nan_weight_or_sum_scores_zero() {
    for line in [
        "ZADD a 0 x ;; ZUNIONSTORE u 1 a WEIGHTS inf ;; ZSCORE u x",
        "ZADD a inf x ;; ZADD b -inf x ;; ZUNIONSTORE u 2 a b ;; ZSCORE u x",
        "ZADD a inf x ;; ZADD b -inf x ;; ZINTERSTORE u 2 a b ;; ZSCORE u x",
        "ZADD a 0 x ;; ZINTERSTORE u 1 a WEIGHTS -inf ;; ZSCORE u x",
        "ZADD a inf x ;; ZADD b 0 x ;; ZINTERSTORE u 2 a b WEIGHTS 1 inf ;; ZSCORE u x",
    ] {
        assert_eq!(last(line), Double(0.0), "{line}");
    }
}

#[test]
fn zincrby_to_nan_is_still_an_error() {
    assert_eq!(
        last("ZADD a inf x ;; ZINCRBY a -inf x"),
        Error("ERR resulting score is not a number (NaN)".into())
    );
}
