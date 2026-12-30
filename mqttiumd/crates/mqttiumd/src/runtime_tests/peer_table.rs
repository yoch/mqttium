//! The table of the connections remembers the row it found last. It answers
//! for each connection as its index does, whichever that row was, whoever
//! left it and whoever took it since.
use super::*;

/// Each connection of `there` is found, at its own row, and none of `gone`:
/// asked for in every order of two, so that each follows each.
fn answers(table: &mut PeerTable, there: &[ConnectionGeneration], gone: &[ConnectionGeneration]) {
    let own = |table: &PeerTable, key: ConnectionGeneration| {
        let (_, peer) = table.iter().find(|(held, _)| **held == key).unwrap();
        std::ptr::from_ref(peer)
    };
    for first in there {
        for second in there {
            for key in [first, second] {
                let peer = own(table, *key);
                assert!(std::ptr::eq(table.get(key).unwrap(), peer), "{key:?}");
                assert!(std::ptr::eq(table.get_mut(key).unwrap(), peer), "{key:?}");
                assert!(table.contains_key(key), "{key:?}");
            }
        }
        for key in gone {
            assert!(table.get(first).is_some());
            assert!(table.get(key).is_none(), "{key:?} after {first:?}");
            assert!(table.get_mut(key).is_none(), "{key:?} after {first:?}");
            assert!(!table.contains_key(key), "{key:?} after {first:?}");
        }
    }
}

#[test]
fn the_row_found_last_answers_for_its_own_connection_only() {
    with_runtime(8, |runtime, _| {
        let (a, _first) = peer(runtime);
        let (b, _second) = peer(runtime);
        let (c, _third) = peer(runtime);
        let table = &mut runtime.peers;
        answers(table, &[a, b, c], &[]);
        // The row found last is that of a connection that has left.
        assert!(table.get(&b).is_some());
        let second = table.remove(&b).unwrap();
        answers(table, &[a, c], &[b]);
        // Another connection takes that row.
        assert!(table.get(&a).is_some());
        let first = table.remove(&a).unwrap();
        assert!(table.insert(b, second).is_none());
        answers(table, &[b, c], &[a]);
        assert!(table.insert(a, first).is_none());
        answers(table, &[a, b, c], &[]);
    });
}

/// The last connection leaves: the table gives its rows back.
#[test]
fn a_table_with_no_connection_left_finds_none() {
    with_runtime(8, |runtime, _| {
        let (a, _client) = peer(runtime);
        let table = &mut runtime.peers;
        assert!(table.get(&a).is_some());
        let peer = table.remove(&a).unwrap();
        assert!(table.get(&a).is_none() && !table.contains_key(&a));
        assert!(table.insert(a, peer).is_none());
        answers(table, &[a], &[]);
    });
}
