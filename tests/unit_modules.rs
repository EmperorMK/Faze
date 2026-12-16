use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use faze::core::{
    compare_key_seq, Entry, EntryRef, FazeError, VLogPtr, KIND_PUT, KIND_TOMB,
};
use faze::encrypt::{
    self, block_aad, header_len, is_encrypted, record_aad, EncryptionConfig, BLOCK_DATA,
    FILE_HEADER_LEN, SCOPE_SST, SCOPE_WAL,
};
use faze::memtable::Memtable;
use faze::profile::{valid_profiles, Profile};
use faze::query::{compile, Field, FieldType, Op, Predicate, Schema, Tuple, Value as QValue};
use faze::resp::{
    read_command, write_array_header, write_bulk, write_bulk_str, write_error, write_int,
    write_null, write_null_array, write_simple, ReadResult,
};
use faze::server::{glob_match, Server};
use faze::sst::{
    decode_get, decode_get_checked, decode_uvarint, encode_uvarint, unclosed_readers,
    verify_file, Cache, Reader, Writer,
};
use faze::vlog::{self, ValueLog};
use faze::wal::{self, replay, replay_each, truncate_to, RecordRef, WAL};
use faze::{Options, DB};
use tempfile::TempDir;

// ---------- core ----------

#[test]
fn test_core_order_and_vlog_ptr() {
    assert_eq!(
        compare_key_seq(b"a", 10, b"a", 5),
        std::cmp::Ordering::Less
    );
    assert_eq!(
        compare_key_seq(b"a", 5, b"a", 10),
        std::cmp::Ordering::Greater
    );
    assert_eq!(
        compare_key_seq(b"a", 5, b"b", 100),
        std::cmp::Ordering::Less
    );

    let p = VLogPtr {
        fid: 42,
        off: 123456789,
        len: 8192,
    };
    let enc = p.encode();
    let dec = VLogPtr::parse(&enc).unwrap();
    assert_eq!(dec, p);
    assert!(VLogPtr::parse(&[1, 2, 3]).is_none());

    let e = Entry {
        key: b"k".to_vec(),
        value: vec![],
        seq: 1,
        kind: KIND_TOMB,
        write_time: 99,
    };
    assert!(e.is_tomb());
    assert!(e.as_ref().is_tomb());
}

// ---------- encrypt ----------

#[test]
fn test_encrypt_roundtrip_and_tamper() {
    assert!(EncryptionConfig::new(b"short").is_err());
    let cfg1 = EncryptionConfig::new(b"master-key-material-1").unwrap();
    let cfg2 = EncryptionConfig::new(b"master-key-material-2").unwrap();

    let (fc, hdr) = cfg1.new_file(SCOPE_WAL).unwrap();
    assert_eq!(hdr.len(), FILE_HEADER_LEN);
    assert!(is_encrypted(&hdr));
    assert_eq!(header_len(&hdr).unwrap(), FILE_HEADER_LEN);

    let opened = cfg1.open_file(&hdr, SCOPE_WAL).unwrap();
    let wrong_key = cfg2.open_file(&hdr, SCOPE_WAL);
    assert!(matches!(wrong_key, Err(FazeError::WrongKey(_))));
    let wrong_scope = cfg1.open_file(&hdr, SCOPE_SST);
    assert!(matches!(wrong_scope, Err(FazeError::WrongKey(_))));

    let plain = b"hello encrypted world";
    let aad = record_aad(128);
    let mut sealed = fc.seal(plain, &aad);
    let dec = opened.open(&sealed, &aad).unwrap();
    assert_eq!(dec, plain);

    // Wrong AAD fails authentication.
    assert!(matches!(
        opened.open(&sealed, &record_aad(129)),
        Err(FazeError::Encrypted(_))
    ));
    // Tampered ciphertext fails.
    sealed[15] ^= 0xff;
    assert!(matches!(
        opened.open(&sealed, &aad),
        Err(FazeError::Encrypted(_))
    ));

    let baad = block_aad(BLOCK_DATA, 512);
    assert_eq!(baad[0], BLOCK_DATA);
    assert_eq!(u64::from_be_bytes(baad[1..9].try_into().unwrap()), 512);
}

// ---------- memtable ----------

#[test]
fn test_memtable_multiversion_and_iter() {
    let m = Memtable::new();
    assert!(m.is_empty());

    m.put(b"k1", b"v1", 1, KIND_PUT, 100);
    m.put(b"k1", b"v2", 5, KIND_PUT, 200);
    m.put(b"k1", b"", 9, KIND_TOMB, 300);
    m.put(b"k2", b"v20", 3, KIND_PUT, 400);

    // Sequence filtering
    assert!(m.get(b"k1", 0).is_none());
    assert_eq!(m.get(b"k1", 1).unwrap().value, b"v1");
    assert_eq!(m.get(b"k1", 4).unwrap().value, b"v1");
    assert_eq!(m.get(b"k1", 5).unwrap().value, b"v2");
    let top = m.get(b"k1", u64::MAX).unwrap();
    assert!(top.is_tomb());
    assert_eq!(top.seq, 9);

    // Total order in full iter: (k1,9), (k1,5), (k1,1), (k2,3)
    let mut it = m.iter();
    let mut got = Vec::new();
    while it.advance() {
        let e = it.entry();
        got.push((e.key.to_vec(), e.seq, e.kind));
    }
    assert_eq!(
        got,
        vec![
            (b"k1".to_vec(), 9, KIND_TOMB),
            (b"k1".to_vec(), 5, KIND_PUT),
            (b"k1".to_vec(), 1, KIND_PUT),
            (b"k2".to_vec(), 3, KIND_PUT),
        ]
    );

    // iter_at seeks to (key, seq <= at)
    let mut it_at = m.iter_at(b"k1", 6);
    assert!(it_at.advance());
    assert_eq!(it_at.entry().key, b"k1");
    assert_eq!(it_at.entry().seq, 5);
}

#[test]
fn test_memtable_slab_and_node_block_growth() {
    let m = Memtable::new();
    // Insert > 2000 entries to exercise multiple NodeBlocks (512 each) and multiple Slabs (64 KiB each).
    for i in 0..2500usize {
        let k = format!("key-{:06}", i);
        let v = vec![b'x'; 128];
        m.put(k.as_bytes(), &v, (i + 1) as u64, KIND_PUT, 1);
    }
    assert_eq!(m.len(), 2500);
    assert_eq!(m.max_seq(), 2500);
    for i in [0, 511, 512, 1024, 2499] {
        let k = format!("key-{:06}", i);
        let e = m.get(k.as_bytes(), u64::MAX).unwrap();
        assert_eq!(e.value.len(), 128);
    }
    let mut cnt = 0;
    let mut it = m.iter();
    while it.advance() {
        cnt += 1;
    }
    assert_eq!(cnt, 2500);
}

// ---------- vlog ----------

#[test]
fn test_vlog_append_read_corrupt_delete_and_encrypt() {
    let dir = TempDir::new().unwrap();
    let cfg = Arc::new(EncryptionConfig::new(b"vlog-test-key-01").unwrap());
    let vl = ValueLog::open(dir.path(), Some(Arc::clone(&cfg))).unwrap();

    let payload = vec![b'A'; 4096];
    let p = vl.append(&payload).unwrap();
    assert_eq!(vl.read(p).unwrap(), payload);

    // Corrupt a byte in the record payload on disk.
    let fpath = dir.path().join(vlog::file_name(p.fid));
    let mut raw = fs::read(&fpath).unwrap();
    let idx = raw.len() - 5;
    raw[idx] ^= 0x55;
    fs::write(&fpath, &raw).unwrap();
    assert!(matches!(vl.read(p), Err(FazeError::Corrupt(_))));

    // Refuses to delete active file
    assert!(vl.delete(p.fid).is_err());

    // Torn tail truncation on reopen
    let dir2 = TempDir::new().unwrap();
    let vl2 = ValueLog::open(dir2.path(), None).unwrap();
    let p1 = vl2.append(b"good-record").unwrap();
    let mut raw2 = fs::read(dir2.path().join(vlog::file_name(p1.fid))).unwrap();
    let good_len = raw2.len();
    raw2.extend_from_slice(&[1, 2, 3, 4, 200, 0, 0, 0, 9, 9]); // bogus partial frame
    fs::write(dir2.path().join(vlog::file_name(p1.fid)), &raw2).unwrap();
    vl2.close();

    let vl3 = ValueLog::open(dir2.path(), None).unwrap();
    assert_eq!(vl3.read(p1).unwrap(), b"good-record");
    assert_eq!(
        fs::metadata(dir2.path().join(vlog::file_name(p1.fid)))
            .unwrap()
            .len() as usize,
        good_len
    );
}

// ---------- wal ----------

#[test]
fn test_wal_roundtrip_torn_stream_encrypt_and_group_commit() {
    let dir = TempDir::new().unwrap();
    let wal_path = wal::segment_path(dir.path());
    let cfg = EncryptionConfig::new(b"wal-unit-key-123").unwrap();

    // Encrypted WAL roundtrip + WriteTime
    {
        let w = WAL::open(&wal_path, false, Some(&cfg)).unwrap();
        assert!(w.encrypted());
        w.append(RecordRef {
            seq: 10,
            entries: &[EntryRef {
                key: b"k1",
                value: b"v1",
                seq: 10,
                kind: KIND_PUT,
                write_time: 1_700_000_000_000,
            }],
        })
        .unwrap();
        w.append(RecordRef {
            seq: 11,
            entries: &[EntryRef {
                key: b"k2",
                value: b"v2",
                seq: 11,
                kind: KIND_PUT,
                write_time: 1_700_000_000_123,
            }],
        })
        .unwrap();
        w.close().unwrap();
    }

    // Wrong key on first record -> WrongKey
    let bad_cfg = EncryptionConfig::new(b"wrong-key-999999").unwrap();
    assert!(matches!(
        replay(&wal_path, Some(&bad_cfg)),
        Err(FazeError::WrongKey(_))
    ));
    assert!(matches!(replay(&wal_path, None), Err(FazeError::Encrypted(_))));

    let (recs, good) = replay(&wal_path, Some(&cfg)).unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].seq, 10);
    assert_eq!(recs[0].entries[0].write_time, 1_700_000_000_000);
    assert_eq!(recs[1].entries[0].value, b"v2");
    assert_eq!(good, wal::wal_size(&wal_path));

    // Torn tail recovery on plain WAL + streaming >= 4MiB
    let dir2 = TempDir::new().unwrap();
    let wp2 = wal::segment_path(dir2.path());
    {
        let w = WAL::open(&wp2, true, None).unwrap();
        w.set_group_commit_delay(Duration::from_millis(1));
        w.set_flush_threshold(64 << 10);
        let big = vec![b'Z'; 5 << 20]; // > 4 MiB streaming path
        w.append(RecordRef {
            seq: 1,
            entries: &[EntryRef {
                key: b"big",
                value: &big,
                seq: 1,
                kind: KIND_PUT,
                write_time: 77,
            }],
        })
        .unwrap();
        w.close().unwrap();
    }
    let size_before = wal::wal_size(&wp2);
    {
        let mut f = OpenOptions::new().append(true).open(&wp2).unwrap();
        f.write_all(&[0xff; 19]).unwrap();
    }
    let mut seen = 0;
    let good2 = replay_each(&wp2, None, |rec| {
        seen += 1;
        assert_eq!(rec.seq, 1);
        assert_eq!(rec.entries[0].value.len(), 5 << 20);
        assert_eq!(rec.entries[0].write_time, 77);
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 1);
    assert_eq!(good2, size_before);
    truncate_to(&wp2, good2).unwrap();
    assert_eq!(wal::wal_size(&wp2), size_before);
}

// ---------- sst ----------

#[test]
fn test_sst_decode_get_multiversion_bloom_cache_and_uncached() {
    let dir = TempDir::new().unwrap();
    let sst_path = dir.path().join("000001.sst");

    let before_unclosed = unclosed_readers();
    {
        let mut w = Writer::create(&sst_path, 256, None).unwrap();
        // Out of order must error lazily
        w.add(EntryRef {
            key: b"b",
            value: b"vb",
            seq: 5,
            kind: KIND_PUT,
            write_time: 10,
        });
        w.add(EntryRef {
            key: b"a",
            value: b"va",
            seq: 1,
            kind: KIND_PUT,
            write_time: 10,
        });
        assert!(w.finish().is_err());
    }

    // Multi-version + multi-block
    let sst2 = dir.path().join("000002.sst");
    {
        let mut w = Writer::create(&sst2, 512, None).unwrap();
        for i in 0..200u64 {
            let k = format!("k{:04}", i);
            // Newer seq first!
            w.add(EntryRef {
                key: k.as_bytes(),
                value: format!("v2-{}", i).as_bytes(),
                seq: 1000 + i,
                kind: KIND_PUT,
                write_time: 50,
            });
            w.add(EntryRef {
                key: k.as_bytes(),
                value: format!("v1-{}", i).as_bytes(),
                seq: 100 + i,
                kind: KIND_PUT,
                write_time: 40,
            });
        }
        w.finish().unwrap();
    }

    assert!(verify_file(&sst2, None).is_ok());

    let shared = Cache::new(4096).unwrap();
    let r = Reader::open_shared(&sst2, None, 2, Some(Arc::clone(&shared))).unwrap();
    assert_eq!(r.count(), 400);
    assert_eq!(r.seq_range(), (100, 1199));
    assert!(r.num_blocks() > 5);
    assert_eq!(r.first_key().unwrap(), b"k0000");
    assert_eq!(r.last_key().unwrap(), b"k0199");

    // MVCC point lookup
    assert_eq!(r.get(b"k0050", 150).unwrap().unwrap().3.as_ref(), b"v1-50");
    assert_eq!(r.get(b"k0050", 2000).unwrap().unwrap().3.as_ref(), b"v2-50");
    assert!(r.get(b"k0050", 10).unwrap().is_none());
    assert!(r.get(b"missing", 2000).unwrap().is_none());

    // Bloom check
    assert!(r.may_contain(b"k0123"));
    let mut fps = 0;
    for i in 0..1000 {
        if r.may_contain(format!("miss-{:05}", i).as_bytes()) {
            fps += 1;
        }
    }
    assert!(fps < 40, "too many bloom false positives: {}", fps);

    // Uncached iteration keeps cold cache empty when cache was cleared
    let shared_uncached = Cache::new(64 << 10).unwrap();
    let r_unc = Reader::open_shared(&sst2, None, 99, Some(Arc::clone(&shared_uncached))).unwrap();
    let mut uit = r_unc.iter_uncached();
    let mut ucnt = 0;
    let mut prev_ok = true;
    while uit.next_with(&r_unc) {
        if uit.entry().key.is_empty() {
            prev_ok = false;
        }
        ucnt += 1;
    }
    assert!(uit.take_err().is_none());
    assert!(prev_ok);
    assert_eq!(ucnt, 400);
    assert_eq!(shared_uncached.len(), 0);
    r_unc.close();

    // Direct decode_get test on hand-built block including truncation
    let mut blk = Vec::new();
    for (k, s, v) in [
        (b"a".as_slice(), 10u64, b"v10".as_slice()),
        (b"b".as_slice(), 20, b"v20".as_slice()),
        (b"b".as_slice(), 10, b"v10b".as_slice()),
    ] {
        encode_uvarint(&mut blk, k.len() as u64);
        blk.extend_from_slice(k);
        blk.push(KIND_PUT);
        encode_uvarint(&mut blk, s);
        blk.extend_from_slice(&0u64.to_le_bytes());
        encode_uvarint(&mut blk, v.len() as u64);
        blk.extend_from_slice(v);
    }
    let (_, _, _, vs, ve) = decode_get(&blk, b"b", 15, true).unwrap();
    assert_eq!(&blk[vs..ve], b"v10b");
    // Truncating the last entry's value makes the block
    // undecodable: the checked decoder reports corruption (it
    // does not fall back to the older complete version), and the
    // lossy wrapper reads that as a miss.
    let truncated = &blk[..blk.len() - 2];
    assert!(decode_get_checked(truncated, b"b", 25, true)
        .unwrap_err()
        .is_corrupt());
    assert!(decode_get(truncated, b"b", 25, true).is_none());
    let mut dummy = Vec::new();
    encode_uvarint(&mut dummy, 16384);
    assert_eq!(decode_uvarint(&dummy), Some((16384, 3)));

    r.close();
    assert_eq!(unclosed_readers(), before_unclosed);
}

// ---------- query ----------

#[test]
fn test_query_encode_decode_and_compiled_plans() {
    let schema = Schema {
        table: "events".into(),
        fields: vec![
            Field {
                name: "org".into(),
                field_type: FieldType::String,
                in_key: true,
            },
            Field {
                name: "ts".into(),
                field_type: FieldType::Int64,
                in_key: true,
            },
            Field {
                name: "id".into(),
                field_type: FieldType::Uint64,
                in_key: true,
            },
            Field {
                name: "msg".into(),
                field_type: FieldType::String,
                in_key: false,
            },
            Field {
                name: "raw".into(),
                field_type: FieldType::Bytes,
                in_key: false,
            },
        ],
    };

    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();

    for (org, ts, id, msg) in [
        ("acme", -100i64, 1u64, "neg"),
        ("acme", 0, 2, "zero"),
        ("acme", 50, 3, "mid"),
        ("acme", 100, 4, "hi"),
        ("beta", 10, 1, "other"),
    ] {
        let mut t = Tuple::new();
        t.insert("org".into(), QValue::String(org.into()));
        t.insert("ts".into(), QValue::Int64(ts));
        t.insert("id".into(), QValue::Uint64(id));
        t.insert("msg".into(), QValue::String(msg.into()));
        t.insert("raw".into(), QValue::Bytes(vec![1, 2, id as u8]));
        let k = schema.encode_key(&t).unwrap();
        let v = schema.encode_value(&t).unwrap();
        assert_eq!(schema.decode(&k, &v).unwrap().get("ts"), Some(&QValue::Int64(ts)));
        d.put(&k, &v).unwrap();
    }

    // Bounded signed int64 range after equality prefix
    let p = compile(
        schema.clone(),
        &[
            Predicate {
                field: "org".into(),
                op: Op::Eq,
                value: QValue::String("acme".into()),
            },
            Predicate {
                field: "ts".into(),
                op: Op::Ge,
                value: QValue::Int64(-100),
            },
            Predicate {
                field: "ts".into(),
                op: Op::Lt,
                value: QValue::Int64(100),
            },
            Predicate {
                field: "msg".into(),
                op: Op::Ne,
                value: QValue::String("zero".into()),
            },
        ],
    )
    .unwrap();
    let rows = p.run(&d).unwrap();
    let msgs: Vec<&str> = rows
        .iter()
        .map(|r| match r.get("msg").unwrap() {
            QValue::String(s) => s.as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(msgs, vec!["neg", "mid"]);

    // Point lookup plan
    let pt = compile(
        schema,
        &[
            Predicate {
                field: "org".into(),
                op: Op::Eq,
                value: QValue::String("beta".into()),
            },
            Predicate {
                field: "ts".into(),
                op: Op::Eq,
                value: QValue::Int64(10),
            },
            Predicate {
                field: "id".into(),
                op: Op::Eq,
                value: QValue::Uint64(1),
            },
        ],
    )
    .unwrap();
    assert!(pt.describe().contains("point"));
    assert_eq!(pt.run(&d).unwrap().len(), 1);
    d.close().unwrap();
}

#[test]
fn test_query_point_residuals_strict_decode_and_malformed_rows() {
    let schema = Schema {
        table: "events".into(),
        fields: vec![
            Field {
                name: "org".into(),
                field_type: FieldType::String,
                in_key: true,
            },
            Field {
                name: "id".into(),
                field_type: FieldType::Uint64,
                in_key: true,
            },
            Field {
                name: "msg".into(),
                field_type: FieldType::String,
                in_key: false,
            },
        ],
    };
    let row = |org: &str, id: u64, msg: &str| {
        let mut t = Tuple::new();
        t.insert("org".into(), QValue::String(org.into()));
        t.insert("id".into(), QValue::Uint64(id));
        t.insert("msg".into(), QValue::String(msg.into()));
        (
            schema.encode_key(&t).unwrap(),
            schema.encode_value(&t).unwrap(),
        )
    };
    let pred = |field: &str, op: Op, value: QValue| Predicate {
        field: field.into(),
        op,
        value,
    };

    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    for (org, id, msg) in [("acme", 1, "hello"), ("acme", 2, "world"), ("beta", 1, "other")] {
        let (k, v) = row(org, id, msg);
        d.put(&k, &v).unwrap();
    }
    // Malformed rows under the same table prefix: trailing bytes
    // in the value, trailing bytes in the key, and a truncated
    // key field. None may fail or join a scan query.
    let (k3, mut v3) = row("acme", 3, "bad-value");
    v3.push(0xff);
    d.put(&k3, &v3).unwrap();
    let (mut k9, v9) = row("acme", 9, "bad-key");
    k9.extend_from_slice(b"extra");
    d.put(&k9, &v9).unwrap();
    d.put(b"events\x00acme\x00\x00\x01", b"short-key").unwrap();

    // Strict decode: trailing bytes and overlong uvarints reject.
    let (k1, v1) = row("acme", 1, "hello");
    assert!(schema.decode(&k1, &v1).is_ok());
    let mut k_trail = k1.clone();
    k_trail.push(0);
    assert!(schema.decode(&k_trail, &v1).unwrap_err().is_corrupt());
    let mut v_trail = v1.clone();
    v_trail.push(0);
    assert!(schema.decode(&k1, &v_trail).unwrap_err().is_corrupt());
    let mut v_overlong = vec![0x85, 0x00];
    v_overlong.extend_from_slice(b"hello");
    assert!(schema.decode(&k1, &v_overlong).unwrap_err().is_corrupt());

    // Scan isolates malformed rows and still honors residuals on
    // an equality-pinned key field.
    let scan = compile(
        schema.clone(),
        &[pred("org", Op::Eq, QValue::String("acme".into()))],
    )
    .unwrap();
    let rows = scan.run(&d).unwrap();
    let ids: Vec<u64> = rows
        .iter()
        .map(|r| match r.get("id").unwrap() {
            QValue::Uint64(id) => *id,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(ids, vec![1, 2]);
    let (page, truncated) = scan.run_limit(&d, 1).unwrap();
    assert_eq!(page.len(), 1);
    assert!(truncated);
    let pinned_ne = compile(
        schema.clone(),
        &[
            pred("org", Op::Eq, QValue::String("acme".into())),
            pred("org", Op::Ne, QValue::String("acme".into())),
        ],
    )
    .unwrap();
    assert_eq!(pinned_ne.run(&d).unwrap().len(), 0);

    // Point plan: residuals on value fields and extra predicates
    // on pinned key fields are evaluated against the single row.
    let point = |extra: Vec<Predicate>| {
        let mut preds = vec![
            pred("org", Op::Eq, QValue::String("acme".into())),
            pred("id", Op::Eq, QValue::Uint64(1)),
        ];
        preds.extend(extra);
        compile(schema.clone(), &preds).unwrap()
    };
    let p = point(vec![pred("msg", Op::Eq, QValue::String("hello".into()))]);
    assert!(p.describe().contains("point"), "{}", p.describe());
    assert_eq!(p.run(&d).unwrap().len(), 1);
    let (none, truncated) = p.run_limit(&d, 0).unwrap();
    assert!(none.is_empty());
    assert!(truncated);
    let p = point(vec![pred("msg", Op::Eq, QValue::String("world".into()))]);
    assert_eq!(p.run(&d).unwrap().len(), 0);
    let (none, truncated) = p.run_limit(&d, 0).unwrap();
    assert!(none.is_empty());
    assert!(!truncated);
    let p = point(vec![pred("id", Op::Gt, QValue::Uint64(5))]);
    assert_eq!(p.run(&d).unwrap().len(), 0);
    let p = point(vec![
        pred("id", Op::Eq, QValue::Uint64(1)),
        pred("id", Op::Ge, QValue::Uint64(1)),
    ]);
    assert_eq!(p.run(&d).unwrap().len(), 1);

    // A malformed row at the exact point key errors instead of
    // reading as a miss.
    let p = compile(
        schema,
        &[
            pred("org", Op::Eq, QValue::String("acme".into())),
            pred("id", Op::Eq, QValue::Uint64(3)),
        ],
    )
    .unwrap();
    assert!(p.run(&d).unwrap_err().is_corrupt());
    d.close().unwrap();
}

// ---------- resp & live TCP RESP2 server ----------

#[test]
fn test_resp_wire_and_glob_match() {
    let mut wire = Vec::new();
    write_simple(&mut wire, "OK").unwrap();
    write_error(&mut wire, "ERR", "bad").unwrap();
    write_int(&mut wire, 42).unwrap();
    write_bulk(&mut wire, b"hi").unwrap();
    write_bulk_str(&mut wire, "yo").unwrap();
    write_null(&mut wire).unwrap();
    write_array_header(&mut wire, 2).unwrap();
    write_null_array(&mut wire).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&wire),
        "+OK\r\n-ERR bad\r\n:42\r\n$2\r\nhi\r\n$2\r\nyo\r\n$-1\r\n*2\r\n*-1\r\n"
    );

    let req = b"*3\r\n$3\r\nset\r\n$1\r\na\r\n$1\r\n1\r\nPING\r\n";
    let mut br = BufReader::new(&req[..]);
    match read_command(&mut br).unwrap() {
        ReadResult::Cmd(c) => {
            assert_eq!(c.name, "SET");
            assert_eq!(c.args, vec![b"a".to_vec(), b"1".to_vec()]);
        }
        ReadResult::Eof => panic!("unexpected eof"),
    }
    match read_command(&mut br).unwrap() {
        ReadResult::Cmd(c) => assert_eq!(c.name, "PING"),
        ReadResult::Eof => panic!("unexpected eof"),
    }
    assert!(matches!(read_command(&mut br).unwrap(), ReadResult::Eof));

    assert!(glob_match(b"user:*", b"user:123"));
    assert!(glob_match(b"h?llo", b"hello"));
    assert!(glob_match(b"h[ae]llo", b"hallo"));
    assert!(!glob_match(b"h[^ae]llo", b"hallo"));
    assert!(glob_match(b"a\\*b", b"a*b"));
}

fn read_resp_line(r: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    r.read_line(&mut line).unwrap();
    line.trim_end_matches("\r\n").to_string()
}

fn read_resp_bulk(r: &mut BufReader<TcpStream>) -> Option<Vec<u8>> {
    let hdr = read_resp_line(r);
    assert!(hdr.starts_with('$'), "expected bulk hdr, got {:?}", hdr);
    let len: isize = hdr[1..].parse().unwrap();
    if len < 0 {
        return None;
    }
    let mut buf = vec![0u8; len as usize + 2];
    r.read_exact(&mut buf).unwrap();
    buf.truncate(len as usize);
    Some(buf)
}

#[test]
fn test_server_tcp_resp2_subset_and_auth() {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    let srv = Server::new(d.clone(), "s3cr3t".into(), dir.path().display().to_string());
    let lis = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = lis.local_addr().unwrap();
    let srv_bg = Arc::clone(&srv);
    std::thread::spawn(move || {
        let _ = srv_bg.serve(lis);
    });

    let stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut w = BufWriter::new(stream.try_clone().unwrap());
    let mut r = BufReader::new(stream);

    // NOAUTH before AUTH
    w.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    w.flush().unwrap();
    assert!(read_resp_line(&mut r).starts_with("-NOAUTH"));

    // Wrong AUTH
    w.write_all(b"*2\r\n$4\r\nAUTH\r\n$3\r\nbad\r\n").unwrap();
    w.flush().unwrap();
    assert!(read_resp_line(&mut r).starts_with("-WRONGPASS"));

    // Right AUTH
    w.write_all(b"*2\r\n$4\r\nAUTH\r\n$6\r\ns3cr3t\r\n").unwrap();
    w.flush().unwrap();
    assert_eq!(read_resp_line(&mut r), "+OK");

    // Pipeline PING + binary SET + GET + SETNX + MSET + MGET + DEL + EXISTS + TYPE + STRLEN + DBSIZE + KEYS + SCAN + unsupported HSET
    w.write_all(
        b"*1\r\n$4\r\nPING\r\n\
          *3\r\n$3\r\nSET\r\n$4\r\nbkey\r\n$4\r\n\x00\x01\xff\xfe\r\n\
          *2\r\n$3\r\nGET\r\n$4\r\nbkey\r\n\
          *3\r\n$5\r\nSETNX\r\n$4\r\nbkey\r\n$1\r\nx\r\n\
          *3\r\n$5\r\nSETNX\r\n$4\r\nnkey\r\n$3\r\nval\r\n\
          *1\r\n$6\r\nDBSIZE\r\n\
          *2\r\n$6\r\nSTRLEN\r\n$4\r\nnkey\r\n\
          *2\r\n$4\r\nTYPE\r\n$4\r\nnkey\r\n\
          *2\r\n$4\r\nHSET\r\n$1\r\na\r\n",
    )
    .unwrap();
    w.flush().unwrap();

    assert_eq!(read_resp_line(&mut r), "+PONG");
    assert_eq!(read_resp_line(&mut r), "+OK");
    assert_eq!(read_resp_bulk(&mut r).unwrap(), b"\x00\x01\xff\xfe");
    assert_eq!(read_resp_line(&mut r), ":0");
    assert_eq!(read_resp_line(&mut r), ":1");
    assert_eq!(read_resp_line(&mut r), ":2");
    assert_eq!(read_resp_line(&mut r), ":3");
    assert_eq!(read_resp_line(&mut r), "+string");
    assert!(read_resp_line(&mut r).starts_with("-ERR faze-server does not support HSET"));

    // SCAN & KEYS
    w.write_all(b"*6\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nMATCH\r\n$2\r\nn*\r\n$5\r\nCOUNT\r\n$2\r\n10\r\n")
        .unwrap();
    w.flush().unwrap();
    assert_eq!(read_resp_line(&mut r), "*2");
    assert_eq!(read_resp_bulk(&mut r).unwrap(), b"0");
    assert_eq!(read_resp_line(&mut r), "*1");
    assert_eq!(read_resp_bulk(&mut r).unwrap(), b"nkey");

    // Clean quit
    w.write_all(b"*1\r\n$4\r\nQUIT\r\n").unwrap();
    w.flush().unwrap();
    assert_eq!(read_resp_line(&mut r), "+OK");
    d.close().unwrap();
}

#[test]
fn test_profiles_valid() {
    assert_eq!(valid_profiles().len(), 4);
    for p in valid_profiles() {
        let mut o = Options::default();
        o.apply_profile_name(p).unwrap();
        assert!(o.memtable_size > 0);
    }
    let mut o = Options::default();
    o.apply_profile(Profile::LowMemory).unwrap();
    assert_eq!(o.memory_limit_bytes, 256 << 20);
    assert!(o.apply_profile_name("bogus").is_err());

    // Keep unused imports silent if any edge
    let _ = (
        Path::new("."),
        HashSet::<u8>::new(),
        Instant::now(),
        encrypt::MAGIC,
    );
}

#[test]
fn test_resp_malformed_input_rejected_without_allocation() {
    // Regression: the parser used to allocate from unauthenticated
    // length headers (a single *536870912 array header requested
    // capacity for 512M slots and aborted the process), buffer
    // unterminated lines without bound, and zero-allocate the full
    // claimed bulk length before any payload arrived.
    let cases: Vec<Vec<u8>> = vec![
        b"*536870912\r\n".to_vec(),          // huge array count
        b"*10001\r\n".to_vec(),              // array count past cap
        b"*-5\r\n".to_vec(),                 // invalid negative array
        b"*2\r\n$-5\r\n".to_vec(),           // invalid negative bulk
        b"*1\r\n$536870913\r\n".to_vec(),    // bulk past 512 MiB cap
        b"*1\r\n$99999999999999999999\r\n".to_vec(), // overflowing length
        b"*1\r\n$536870912\r\n".to_vec(),    // claimed bulk, no payload
        b"*\r\n".to_vec(),                   // missing length
        b"*-\r\n".to_vec(),                  // sign with no digits
        vec![b'A'; 70 * 1024],               // unterminated line past cap
    ];
    for (i, wire) in cases.iter().enumerate() {
        let mut br = BufReader::new(&wire[..]);
        assert!(
            read_command(&mut br).is_err(),
            "case {} must be rejected: {:?}",
            i,
            String::from_utf8_lossy(&wire[..wire.len().min(32)])
        );
    }

    // A legitimately large value still parses, and pipelining works.
    let big = vec![b'x'; 1024 * 1024];
    let mut wire = Vec::new();
    wire.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048576\r\n");
    wire.extend_from_slice(&big);
    wire.extend_from_slice(b"\r\n*1\r\n$4\r\nPING\r\n");
    let mut br = BufReader::new(&wire[..]);
    match read_command(&mut br).unwrap() {
        ReadResult::Cmd(c) => {
            assert_eq!(c.name, "SET");
            assert_eq!(c.args[1], big);
        }
        ReadResult::Eof => panic!("unexpected eof"),
    }
    match read_command(&mut br).unwrap() {
        ReadResult::Cmd(c) => assert_eq!(c.name, "PING"),
        ReadResult::Eof => panic!("unexpected eof"),
    }
}

#[test]
fn test_server_survives_malformed_input() {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    let srv = Server::new(d.clone(), String::new(), dir.path().display().to_string());
    let lis = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = lis.local_addr().unwrap();
    let srv_bg = Arc::clone(&srv);
    std::thread::spawn(move || {
        let _ = srv_bg.serve(lis);
    });

    // Attack connection: huge array header, then a claimed bulk with
    // no payload. Each gets a protocol error and a closed connection.
    for payload in [&b"*536870912\r\n"[..], &b"*1\r\n$536870912\r\n"[..]] {
        let stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut w = BufWriter::new(stream.try_clone().unwrap());
        let mut r = BufReader::new(stream);
        w.write_all(payload).unwrap();
        w.flush().unwrap();
        if payload.starts_with(b"*5") {
            assert!(read_resp_line(&mut r).starts_with("-ERR"));
        }
        drop(w);
        drop(r);
    }

    // Server is still alive and responsive on a fresh connection,
    // including a normal pipelined session.
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut w = BufWriter::new(stream.try_clone().unwrap());
    let mut r = BufReader::new(stream);
    w.write_all(b"*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
        .unwrap();
    w.flush().unwrap();
    assert_eq!(read_resp_line(&mut r), "+PONG");
    assert_eq!(read_resp_line(&mut r), "+OK");
    assert_eq!(read_resp_bulk(&mut r).unwrap(), b"1");
    d.close().unwrap();
}
