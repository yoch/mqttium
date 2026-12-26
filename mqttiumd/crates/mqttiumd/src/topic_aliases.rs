//! How many Topic Aliases a listener lets its clients give (MQTT 5
//! §3.3.2.3.4).

pub(crate) use mqttiumd_wire::topic_aliases::{Aliases, DEFAULT, TopicAliases};

/// What an alias takes beside the bytes of its topic: its place, twice that
/// while the table grows, and the header of its allocation.
const PLACE: u64 = 48;

/// What a listener's configuration says of its clients.
#[derive(Clone, Copy)]
pub(crate) struct Written {
    pub(crate) max_connections: Option<usize>,
    pub(crate) max_topic_alias: Option<u16>,
}

/// The maximum of each of the `listeners`, so that the topics of all the
/// aliases that `connections` clients may give, each of `longest` bytes, take
/// an eighth of the `memory` at most, as the connections themselves
/// (`ConnectionLimit`). They count twice: a connection has them as the packets
/// that it has read leave them, and as those that wait behind a publication
/// will. Nothing counts them during the run. A listener that writes none has
/// `DEFAULT`, or as many as that leaves room for. An error: the bytes that
/// those that are written could take, and that eighth.
pub(crate) fn maxima(
    listeners: &[Written],
    connections: usize,
    longest: u16,
    memory: Option<u64>,
) -> Result<Vec<u16>, (u64, u64)> {
    let room = memory.map_or(u64::MAX, |memory| memory / 8);
    let each = 2 * (u64::from(longest) + PLACE);
    let share = room / (each * connections.max(1) as u64);
    let share = u16::try_from(share).unwrap_or(u16::MAX).min(DEFAULT);
    let maxima: Vec<_> = listeners
        .iter()
        .map(|listener| listener.max_topic_alias.unwrap_or(share))
        .collect();
    // At worst the connections are all where a client may give the most.
    let mut most: Vec<_> = maxima.iter().zip(listeners).collect();
    most.sort_unstable_by_key(|(maximum, _)| std::cmp::Reverse(**maximum));
    let (mut left, mut bytes) = (connections, 0);
    for (maximum, listener) in most {
        let here = left.min(listener.max_connections.unwrap_or(left));
        left -= here;
        bytes += here as u64 * u64::from(*maximum) * each;
    }
    if bytes <= room {
        Ok(maxima)
    } else {
        Err((bytes, room))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The most that the clients can keep has room, whatever the listeners
    /// say, or the start is refused.
    #[test]
    fn the_topics_of_every_alias_have_room() {
        const MIB: u64 = 1 << 20;
        let of = |max_connections, max_topic_alias| Written {
            max_connections,
            max_topic_alias,
        };
        let any = of(None, None);
        for (listeners, connections, longest, memory, expected) in [
            // 4,096 clients, 10 topics of 1,024 bytes: twice 41.9 MiB.
            (&[any][..], 4_096, 1_024, Some(8 << 30), Some(&[10][..])),
            (&[any], 4_096, 1_024, Some(670 * MIB), Some(&[10])),
            (&[any], 4_096, 1_024, Some(669 * MIB), Some(&[9])),
            (&[any], 4_096, u16::MAX, Some(16 << 30), Some(&[3])),
            (&[any], 100_000, u16::MAX, Some(8 << 30), Some(&[0])),
            (&[any], 100_000, u16::MAX, None, Some(&[10])),
            (&[any], 0, 1_024, Some(8 << 30), Some(&[10])),
            // One that is written is never lowered.
            (&[of(None, Some(10))], 4_096, 1_024, Some(669 * MIB), None),
            (
                &[of(None, Some(9))],
                4_096,
                1_024,
                Some(669 * MIB),
                Some(&[9]),
            ),
            (&[of(None, Some(0))], 4_096, u16::MAX, Some(0), Some(&[0])),
            (
                &[of(None, Some(u16::MAX))],
                4_096,
                1_024,
                None,
                Some(&[u16::MAX]),
            ),
            // Few connections of 1,000 aliases beside the others.
            (
                &[any, of(Some(8), Some(1_000))],
                4_096,
                1_024,
                Some(8 << 30),
                Some(&[10, 1_000]),
            ),
            (
                &[any, of(Some(800), Some(1_000))],
                4_096,
                1_024,
                Some(8 << 30),
                None,
            ),
        ] {
            let maxima = maxima(listeners, connections, longest, memory);
            assert_eq!(
                maxima.as_deref().ok(),
                expected,
                "{connections} of {longest} in {memory:?}: {maxima:?}"
            );
        }
    }
}
