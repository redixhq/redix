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
fn pfadd_without_elements_reports_a_new_key() {
    assert_eq!(
        replies("PFADD p ;; EXISTS p ;; PFADD p ;; PFCOUNT p"),
        vec![Int(1), Int(1), Int(0), Int(0)]
    );
}

#[test]
fn pfadd_reports_only_register_changes_on_an_existing_key() {
    assert_eq!(
        replies("PFADD p a ;; PFADD p ;; PFADD p a ;; PFADD p b"),
        vec![Int(1), Int(0), Int(0), Int(1)]
    );
}
