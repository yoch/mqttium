use super::*;

/// The mask of the examples of RFC 6455, section 5.7.
const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];

/// A frame of a client, with its first byte as it is. Section 5.3 gives the
/// mask of each byte.
pub(crate) fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![first];
    match payload.len() {
        length @ 0..126 => frame.push(MASK | length as u8),
        length @ 126..65_536 => {
            frame.push(MASK | 126);
            frame.extend((length as u16).to_be_bytes());
        }
        length => {
            frame.push(MASK | 127);
            frame.extend((length as u64).to_be_bytes());
        }
    }
    frame.extend(KEY);
    frame.extend((0..).zip(payload).map(|(i, byte)| byte ^ KEY[i % 4]));
    frame
}

/// What a client said until it closed, was at fault or said no more.
#[derive(Debug, Default, PartialEq, Eq)]
struct Heard {
    data: Vec<u8>,
    pongs: Vec<Vec<u8>>,
    close: Option<Vec<u8>>,
    fault: Option<Fault>,
}

fn hear<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> Heard {
    let (mut reader, mut heard) = (Reader::default(), Heard::default());
    for part in parts {
        let mut part = part.to_vec();
        let mut rest = &mut part[..];
        while !rest.is_empty() {
            let (taken, event) = match reader.read(rest) {
                Ok(read) => read,
                Err(fault) => {
                    heard.fault = Some(fault);
                    return heard;
                }
            };
            match event {
                Event::More => assert_eq!(taken, rest.len()),
                Event::Data(count) => heard.data.extend(&rest[taken - count..taken]),
                Event::Ping(pong) => heard.pongs.push(pong.as_bytes().to_vec()),
                Event::Close(answer) => {
                    heard.close = Some(answer.as_bytes().to_vec());
                    return heard;
                }
            }
            rest = &mut rest[taken..];
        }
    }
    heard
}

/// What `bytes` say, which is the same whatever the cuts.
fn hear_cut_at_every_place(bytes: &[u8]) -> Heard {
    let heard = hear([bytes]);
    for cut in 0..=bytes.len() {
        let (first, second) = bytes.split_at(cut);
        assert_eq!(hear([first, second]), heard, "cut at {cut}");
    }
    for size in 1..=20 {
        assert_eq!(hear(bytes.chunks(size)), heard, "{size} bytes at a time");
    }
    heard
}

fn data(data: impl Into<Vec<u8>>) -> Heard {
    Heard {
        data: data.into(),
        ..Heard::default()
    }
}

fn fault(fault: Fault) -> Heard {
    Heard {
        fault: Some(fault),
        ..Heard::default()
    }
}

#[test]
fn the_masked_examples_of_the_rfc_are_read() {
    // Its text frame, sent as a binary one, and its Pong.
    let hello = [0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58];
    let with = |first: u8| [&[first][..], &hello].concat();
    assert_eq!(hear_cut_at_every_place(&with(0x82)), data("Hello"));
    assert_eq!(hear_cut_at_every_place(&with(0x8a)), data(""));
    // As a Ping, it gets the Pong of the server, which is not masked.
    let pong = [0x8a, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f].to_vec();
    assert_eq!(hear_cut_at_every_place(&with(0x89)).pongs, [pong]);
    // As the text that it is, it is refused.
    assert_eq!(hear_cut_at_every_place(&with(0x81)), fault(Fault::Text));
}

#[test]
fn the_frames_are_one_stream_whatever_the_cuts() {
    let long: Vec<u8> = (0..200).collect();
    let bytes = [
        frame(0x82, b"one"),
        frame(0x82, b""),
        // A message in four frames, with control frames between them.
        frame(0x02, b"two"),
        frame(0x89, b"ping"),
        frame(0x00, &long),
        frame(0x89, b""),
        frame(0x8a, b"not asked for"),
        frame(0x00, b""),
        frame(0x80, b"end"),
        frame(0x82, b"three"),
        frame(0x88, b"\x03\xe8bye"),
        // Not read any more.
        frame(0x81, b"after"),
    ]
    .concat();
    assert_eq!(
        hear_cut_at_every_place(&bytes),
        Heard {
            data: [b"onetwo", &long[..], b"endthree"].concat(),
            pongs: vec![b"\x8a\x04ping".to_vec(), b"\x8a\x00".to_vec()],
            close: Some(b"\x88\x02\x03\xe8".to_vec()),
            fault: None,
        }
    );
}

#[test]
fn a_long_frame_is_read_where_it_stands_or_straight_to_its_place() {
    let payload: Vec<u8> = (0..70_001u32).map(|i| (i % 251) as u8).collect();
    let bytes = [frame(0x82, &payload), frame(0x82, b"next")].concat();
    let whole = data([&payload[..], b"next"].concat());
    for cut in 0..=20 {
        let (first, second) = bytes.split_at(cut);
        assert_eq!(hear([first, second]), whole, "cut at {cut}");
    }
    for size in [1, 7, 4_096, 65_537, bytes.len()] {
        assert_eq!(hear(bytes.chunks(size)), whole, "{size} bytes at a time");
    }

    // The header, then the payload as the socket gives it.
    for size in [1, 7, 4_096, 65_537, bytes.len()] {
        let mut reader = Reader::default();
        assert_eq!(reader.data_ahead(size), 0);
        let (header, mut rest) = bytes.split_at(14);
        let (taken, event) = reader.read(&mut header.to_vec()).unwrap();
        assert!(matches!(event, Event::More));
        assert_eq!(taken, 14);
        let mut body = Vec::new();
        while reader.data_ahead(size) > 0 {
            let start = body.len();
            let (now, later) = rest.split_at(reader.data_ahead(size));
            body.extend(now);
            reader.unmask(&mut body[start..]);
            rest = later;
        }
        assert!(body == payload, "{size} bytes at a time");
        let mut rest = rest.to_vec();
        let (_, event) = reader.read(&mut rest).unwrap();
        assert!(matches!(event, Event::Data(4)));
        assert!(rest.ends_with(b"next"));
    }
}

#[test]
fn the_payload_of_a_control_frame_is_no_data_ahead() {
    for first in [0x88, 0x89, 0x8a] {
        let mut reader = Reader::default();
        let mut header = frame(first, b"abcd");
        header.truncate(6);
        reader.read(&mut header).unwrap();
        assert_eq!(reader.data_ahead(100), 0);
    }
}

#[test]
fn a_length_is_counted_and_takes_no_memory() {
    // Nothing in the reader grows with what a frame announces.
    assert!(size_of::<Reader>() <= 48);
    let mut bytes = b"\x82\xff\x7f\xff\xff\xff\xff\xff\xff\xff".to_vec();
    bytes.extend(KEY);
    bytes.extend((0..).zip(b"some of it").map(|(i, byte)| byte ^ KEY[i % 4]));
    assert_eq!(hear_cut_at_every_place(&bytes), data("some of it"));
}

#[test]
fn a_length_has_its_fewest_bytes() {
    let header = |length: &[u8]| [&[0x82][..], length, &KEY].concat();
    for (length, refused) in [
        (&b"\xfe\x00\x7d"[..], true),
        (b"\xfe\x00\x7e", false),
        (b"\xfe\xff\xff", false),
        (b"\xff\x00\x00\x00\x00\x00\x00\xff\xff", true),
        (b"\xff\x00\x00\x00\x00\x00\x01\x00\x00", false),
        (b"\xff\x7f\xff\xff\xff\xff\xff\xff\xff", false),
        (b"\xff\x80\x00\x00\x00\x00\x00\x00\x00", true),
    ] {
        let heard = hear_cut_at_every_place(&header(length));
        let expected = if refused {
            fault(Fault::Length)
        } else {
            data("")
        };
        assert_eq!(heard, expected, "{length:02x?}");
    }
}

#[test]
fn a_frame_without_a_mask_is_refused() {
    for first in [0x82, 0x88, 0x89, 0x8a] {
        let heard = hear_cut_at_every_place(&[first, 0x02, 0x03, 0xe8]);
        assert_eq!(heard, fault(Fault::Unmasked), "{first:02x}");
    }
}

/// Which first bytes a frame may have, of the 256, between two messages and
/// in the middle of one.
#[test]
fn a_frame_begins_as_the_protocol_allows() {
    for in_message in [false, true] {
        for first in 0..=255 {
            let before = if in_message {
                frame(0x02, b"")
            } else {
                Vec::new()
            };
            let heard = hear_cut_at_every_place(&[before, frame(first, b"")].concat());
            let expected = match first {
                0x01 | 0x81 => Some(Fault::Text),
                0x88..=0x8a => None,
                0x00 | 0x80 if in_message => None,
                0x02 | 0x82 if !in_message => None,
                _ => Some(Fault::Protocol),
            };
            assert_eq!(heard.fault, expected, "{first:02x}, {in_message}");
            assert_eq!(heard.close.is_some(), first == 0x88);
            assert_eq!(heard.pongs.len(), usize::from(first == 0x89));
        }
    }
}

#[test]
fn a_message_ends_with_its_last_frame() {
    let two = [frame(0x02, b"a"), frame(0x80, b"b")].concat();
    let heard = |last| hear_cut_at_every_place(&[&two[..], &frame(last, b"c")].concat());
    assert_eq!(heard(0x82), data("abc"));
    assert_eq!(heard(0x80).fault, Some(Fault::Protocol));
}

#[test]
fn a_control_frame_has_125_bytes_at_most() {
    let payload = [b'x'; 126];
    let heard = hear_cut_at_every_place(&frame(0x89, &payload[..125]));
    let pong = [b"\x8a\x7d", &payload[..125]].concat();
    assert_eq!(heard.pongs, [pong]);
    for first in [0x88, 0x89, 0x8a] {
        let heard = hear_cut_at_every_place(&frame(first, &payload));
        assert_eq!(heard, fault(Fault::Protocol), "{first:02x}");
    }
}

#[test]
fn a_close_is_answered_with_its_status() {
    let heard = |payload: &[u8]| hear_cut_at_every_place(&frame(0x88, payload));
    // Without a status, the answer has none.
    assert_eq!(heard(b"").close.unwrap(), b"\x88\x00");
    for status in [1000, 1001, 1002, 1003, 1007, 1011, 1014, 3000, 4999] {
        let status = u16::to_be_bytes(status);
        let answer = [b"\x88\x02", &status[..]].concat();
        assert_eq!(heard(&status).close.unwrap(), answer);
        let with_reason = [&status[..], "\u{e9}t\u{e9}".as_bytes()].concat();
        assert_eq!(heard(&with_reason).close.unwrap(), answer);
    }
    for status in [
        0, 999, 1004, 1005, 1006, 1015, 1016, 2000, 2999, 5000, 65_535,
    ] {
        let heard = heard(&u16::to_be_bytes(status));
        assert_eq!(heard, fault(Fault::Protocol), "{status}");
    }
    assert_eq!(heard(b"\x03"), fault(Fault::Protocol));
    assert_eq!(heard(b"\x03\xe8\xff"), fault(Fault::Protocol));
}

#[test]
fn each_byte_has_its_mask_whatever_the_lengths() {
    let plain: Vec<u8> = (0..40).collect();
    for length in 0..=plain.len() {
        let bytes = frame(0x82, &plain[..length]);
        assert_eq!(hear_cut_at_every_place(&bytes), data(&plain[..length]));
    }
}

#[test]
fn the_server_writes_its_frames_as_the_rfc_has_them() {
    for (length, header) in [
        (0, &b"\x82\x00"[..]),
        (125, b"\x82\x7d"),
        (126, b"\x82\x7e\x00\x7e"),
        // The two examples of section 5.7.
        (256, b"\x82\x7e\x01\x00"),
        (65_536, b"\x82\x7f\x00\x00\x00\x00\x00\x01\x00\x00"),
        (65_535, b"\x82\x7e\xff\xff"),
    ] {
        assert_eq!(Header::binary(length).as_bytes(), header, "{length}");
    }
    assert_eq!(Control::close(1000).as_bytes(), b"\x88\x02\x03\xe8");
    for (fault, status) in [
        (Fault::Text, 1003),
        (Fault::Unmasked, 1002),
        (Fault::Length, 1002),
        (Fault::Protocol, 1002),
    ] {
        assert_eq!(fault.status(), status);
    }
}

/// Bytes unmasked and not taken are the same when they come again, wherever
/// the reader stops in them.
#[test]
fn what_is_not_taken_comes_again() {
    let payload: Vec<u8> = (0..40).collect();
    let bytes = frame(0x82, &payload);
    let header = bytes.len() - payload.len();
    for taken in 0..=payload.len() {
        for end in taken..=payload.len() {
            let mut reader = Reader::default();
            let mut first = bytes[..header + end].to_vec();
            if end > 0 {
                let (count, event) = reader.read(&mut first).unwrap();
                assert!(matches!(event, Event::Data(count) if count == end));
                assert_eq!(count, header + end);
                assert_eq!(first[header..], payload[..end]);
                reader.come_again(end - taken);
            } else {
                assert!(matches!(reader.read(&mut first), Ok((_, Event::More))));
            }
            let mut second = bytes[header + taken..].to_vec();
            if second.is_empty() {
                continue;
            }
            let (count, event) = reader.read(&mut second).unwrap();
            assert!(matches!(event, Event::Data(left) if left == count));
            assert_eq!(second, payload[taken..], "{taken} of {end}");
        }
    }
}
