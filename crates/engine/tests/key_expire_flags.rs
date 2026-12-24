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

fn replies(line: &str) -> Vec<Reply> {
    let engine = Engine::open(1, None).unwrap();
    let mut conn = engine.connect(1);
    line.split(" ;; ")
        .map(|cmd| conn.execute(0, vec![op(cmd)], false))
        .collect()
}

#[test]
fn expire_accepts_xx_with_gt_or_lt() {
    let r = replies(
        "SET k v ;; EXPIRE k 10 XX LT ;; EXPIRE k 100 ;; EXPIRE k 10 XX LT ;; TTL k ;; PEXPIRE k 50000 XX GT ;; TTL k",
    );
    assert_eq!(r[1..], [Int(0), Int(1), Int(1), Int(10), Int(1), Int(50)]);
}

#[test]
fn expire_rejects_incompatible_flags() {
    let nx = Error("ERR NX and XX, GT or LT options at the same time are not compatible".into());
    let gt_lt = Error("ERR GT and LT options at the same time are not compatible".into());
    assert_eq!(replies("SET k v ;; EXPIRE k 10 NX GT")[1], nx);
    assert_eq!(replies("SET k v ;; EXPIREAT k 9999999999 XX NX")[1], nx);
    assert_eq!(replies("SET k v ;; EXPIRE k 10 GT LT")[1], gt_lt);
    assert_eq!(
        replies("SET k v ;; EXPIRE k abc FOO")[1],
        Error("ERR Unsupported option FOO".into())
    );
}
