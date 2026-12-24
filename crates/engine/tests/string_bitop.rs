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
fn bitop_with_an_empty_result_deletes_the_destination() {
    for line in [
        "SET d x ;; BITOP OR d nokey ;; EXISTS d",
        "SET d x ;; BITOP NOT d nokey ;; EXISTS d",
        "SET d x ;; BITOP AND d nokey1 nokey2 ;; EXISTS d",
    ] {
        assert_eq!(replies(line)[1..], [Int(0), Int(0)], "{line}");
    }
}

#[test]
fn bitop_stores_a_result_that_is_not_empty() {
    assert_eq!(
        replies("SET a ab ;; SET d x ;; BITOP XOR d a nokey ;; GET d")[2..],
        [Int(2), Bulk(b"ab".to_vec())]
    );
}
