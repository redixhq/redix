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

// "ab" is 0x61 0x62: 0110_0001 0110_0010.

#[test]
fn bitpos_byte_end_is_inclusive() {
    let r = replies("SET k ab ;; BITPOS k 0 1 1 ;; BITPOS k 1 -1 -1 ;; BITPOS k 1 1 -1 BYTE");
    assert_eq!(r[1..], [Int(8), Int(9), Int(9)]);
}

#[test]
fn bitpos_bit_mode_counts_bits() {
    let r = replies(
        "SET k ab ;; BITPOS k 1 9 9 BIT ;; BITPOS k 1 1 1 BIT ;; BITPOS k 0 0 -1 BIT ;; BITPOS k 1 -7 -1 BIT ;; BITPOS k 0 1 2 BIT",
    );
    assert_eq!(r[1..], [Int(9), Int(1), Int(0), Int(9), Int(-1)]);
}

#[test]
fn bitpos_empty_ranges_return_minus_one() {
    assert_eq!(replies("SET k ab ;; BITPOS k 1 5 2 BIT")[1], Int(-1));
    assert_eq!(
        replies("SETRANGE k 0 x ;; SET k ab ;; BITPOS k 0 100")[2],
        Int(-1)
    );
}

#[test]
fn bitpos_zero_without_end_runs_past_the_string() {
    // 0xff has no 0 bit, so only the implicit right padding can match.
    let ones = (0..8)
        .map(|i| format!("SETBIT k {i} 1"))
        .collect::<Vec<_>>()
        .join(" ;; ");
    let r = replies(&format!(
        "{ones} ;; BITPOS k 0 ;; BITPOS k 0 0 ;; BITPOS k 0 0 0 ;; BITPOS k 0 0 0 BIT"
    ));
    assert_eq!(r[8..], [Int(8), Int(8), Int(-1), Int(-1)]);
}

fn bytes_op(args: &[&[u8]]) -> Op {
    Op::parse(args.iter().map(|a| a.to_vec()).collect()).unwrap()
}

fn binary_replies(cmds: &[Vec<Vec<u8>>]) -> Vec<Reply> {
    let engine = Engine::open(1, None).unwrap();
    let mut conn = engine.connect(1);
    cmds.iter()
        .map(|c| {
            let args: Vec<Vec<u8>> = c.clone();
            let refs: Vec<&[u8]> = args.iter().map(|a| a.as_slice()).collect();
            conn.execute(0, vec![bytes_op(&refs)], false)
        })
        .collect()
}

fn set_bits(bits: &[i64], clear: &[i64]) -> Vec<Vec<Vec<u8>>> {
    let mut cmds = vec![vec![b"SET".to_vec(), b"k".to_vec(), b"".to_vec()]];
    for &b in bits {
        cmds.push(vec![
            b"SETBIT".to_vec(),
            b"k".to_vec(),
            b.to_string().into_bytes(),
            b"1".to_vec(),
        ]);
    }
    for &b in clear {
        cmds.push(vec![
            b"SETBIT".to_vec(),
            b"k".to_vec(),
            b.to_string().into_bytes(),
            b"0".to_vec(),
        ]);
    }
    cmds
}

fn bitpos(bits: &[i64], clear: &[i64], args: &[&[u8]]) -> Reply {
    let mut cmds = set_bits(bits, clear);
    let mut cmd = vec![b"BITPOS".to_vec(), b"k".to_vec()];
    cmd.extend(args.iter().map(|a| a.to_vec()));
    cmds.push(cmd);
    let r = binary_replies(&cmds);
    r.last().unwrap().clone()
}

#[test]
fn bitpos_skips_whole_words_of_the_opposite_bit() {
    // 24 bytes: bits 0..191 set, bit 128 cleared. The first zero is byte 16, bit 0.
    let all: Vec<i64> = (0..192).collect();
    assert_eq!(bitpos(&all, &[128], &[b"0"]), Int(128));
    assert_eq!(bitpos(&all, &[128], &[b"0", b"0"]), Int(128));
    assert_eq!(bitpos(&all, &[128], &[b"0", b"16"]), Int(128));
    assert_eq!(bitpos(&all, &[128], &[b"0", b"16", b"16"]), Int(128));
    assert_eq!(
        bitpos(&all, &[128], &[b"0", b"128", b"128", b"BIT"]),
        Int(128)
    );
    assert_eq!(bitpos(&all, &[128], &[b"0", b"16", b"16", b"BIT"]), Int(-1));
    // Searching for a set bit in a full payload finds the first one.
    assert_eq!(bitpos(&all, &[], &[b"1"]), Int(0));
}

#[test]
fn bitpos_handles_unaligned_partial_words() {
    // One set bit at 79: 10 bytes, the match sits in the trailing partial word.
    assert_eq!(bitpos(&[79], &[], &[b"1"]), Int(79));
    assert_eq!(bitpos(&[79], &[], &[b"1", b"71", b"79", b"BIT"]), Int(79));
    assert_eq!(bitpos(&[79], &[], &[b"1", b"0", b"9"]), Int(79));
    assert_eq!(bitpos(&[79], &[], &[b"1", b"0", b"8"]), Int(-1));
    assert_eq!(bitpos(&[79], &[], &[b"1", b"80"]), Int(-1));
    // Unaligned start inside the first byte.
    assert_eq!(bitpos(&[3], &[], &[b"1", b"3", b"3", b"BIT"]), Int(3));
    assert_eq!(bitpos(&[3], &[], &[b"0", b"0", b"2", b"BIT"]), Int(0));
    assert_eq!(bitpos(&[3], &[], &[b"0", b"0", b"3", b"BIT"]), Int(0));
    assert_eq!(bitpos(&[3], &[], &[b"1", b"4", b"7", b"BIT"]), Int(-1));
}

#[test]
fn bitpos_implicit_zero_padding_is_observable() {
    // One full byte of ones: the first zero is the implicit padding after it.
    let ones: Vec<i64> = (0..8).collect();
    assert_eq!(bitpos(&ones, &[], &[b"0"]), Int(8));
    assert_eq!(bitpos(&ones, &[], &[b"0", b"0"]), Int(8));
    assert_eq!(bitpos(&ones, &[], &[b"0", b"0", b"0"]), Int(-1));
    assert_eq!(bitpos(&ones, &[], &[b"0", b"0", b"0", b"BIT"]), Int(-1));
    assert_eq!(bitpos(&ones, &[], &[b"1", b"8"]), Int(-1));
}
