use super::{ClusterTime, MICROS_PER_SECOND, TIME_KEEPER_BEGIN, choose_time, decode_entry};

const NOW: i64 = 1_000 * MICROS_PER_SECOND;
const HOUR: i64 = 3_600 * MICROS_PER_SECOND;

#[test]
fn given_time_keeper_entry_when_decoded_then_it_names_the_time_of_a_version() {
    let key = [TIME_KEEPER_BEGIN, b"\x18k*\xbf\""].concat();

    let entry = decode_entry(&key, b"\x18\x011\x8f\xf0").unwrap();

    assert_eq!(entry.micros, 0x6b2a_bf22 * MICROS_PER_SECOND);
    assert_eq!(entry.version, 0x0131_8ff0);
}

#[test]
fn given_the_writer_before_had_a_fast_clock_when_a_snapshot_is_dated_then_it_keeps_its_own_time() {
    assert_eq!(choose_time(NOW, NOW + HOUR, Some(NOW)), NOW);
    // The cluster lost 40 minutes while its machine slept.
    let cluster = NOW - 2_400 * MICROS_PER_SECOND;
    assert_eq!(choose_time(NOW, NOW + HOUR, Some(cluster)), NOW);
}

#[test]
fn given_this_writer_has_a_slow_clock_when_a_snapshot_is_dated_then_time_does_not_go_back() {
    assert_eq!(choose_time(NOW - HOUR, NOW, Some(NOW)), NOW);
    let cluster = NOW - 2_400 * MICROS_PER_SECOND;
    assert_eq!(choose_time(NOW - HOUR, NOW, Some(cluster)), NOW);
}

#[test]
fn given_cluster_skipped_versions_when_its_newest_entry_is_read_then_it_tells_no_time() {
    let entry = ClusterTime {
        version: 500 * MICROS_PER_SECOND,
        micros: NOW,
    };

    assert_eq!(
        entry.micros_at(entry.version + 4 * MICROS_PER_SECOND),
        Some(NOW + 4 * MICROS_PER_SECOND)
    );
    assert_eq!(
        entry.micros_at(entry.version + 100 * MICROS_PER_SECOND),
        None
    );
    assert_eq!(choose_time(NOW, NOW + HOUR, None), NOW);
}
