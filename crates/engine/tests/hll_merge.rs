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
fn pfmerge_with_only_a_destination_creates_an_empty_hll() {
    let r = replies("PFMERGE e ;; EXISTS e ;; PFCOUNT e");
    assert_eq!(r[1..], [Int(1), Int(0)]);
}

#[test]
fn pfmerge_with_only_a_destination_keeps_its_value() {
    let r = replies("PFADD a x y ;; PFMERGE a ;; PFCOUNT a");
    assert_eq!(r[2], Int(2));
}
