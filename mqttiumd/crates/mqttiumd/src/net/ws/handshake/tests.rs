use super::*;

/// The example of RFC 6455, section 1.3, for MQTT.
pub(crate) const EXAMPLE: &str = "GET /chat HTTP/1.1\r\n\
     Host: server.example.com\r\n\
     Upgrade: websocket\r\n\
     Connection: Upgrade\r\n\
     Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
     Origin: http://example.com\r\n\
     Sec-WebSocket-Protocol: mqtt\r\n\
     Sec-WebSocket-Version: 13\r\n\r\n";

/// Its answer, with the accept key that the RFC gives.
pub(crate) const ANSWER: &str = "HTTP/1.1 101 Switching Protocols\r\n\
     Upgrade: websocket\r\n\
     Connection: Upgrade\r\n\
     Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\
     Sec-WebSocket-Protocol: mqtt\r\n\r\n";

const LIMIT: usize = 4_096;

/// The answer to `bytes` that come in these parts, and how many of all of
/// them belong to the request.
fn answer_in_parts<'a>(
    parts: impl IntoIterator<Item = &'a [u8]>,
    limit: usize,
    origins: &[String],
) -> Result<Option<Granted>, Refusal> {
    let (mut request, mut before) = (Request::default(), 0);
    for part in parts {
        if let Some(mut granted) = request.read(part, limit, origins)? {
            granted.taken += before;
            return Ok(Some(granted));
        }
        before += part.len();
    }
    Ok(None)
}

/// The answer to `bytes`, which is the same whatever the cuts.
fn answer_with(
    bytes: impl AsRef<[u8]>,
    limit: usize,
    origins: &[String],
) -> Result<Option<Granted>, Refusal> {
    let bytes = bytes.as_ref();
    let answer = answer_in_parts([bytes], limit, origins);
    for cut in 0..=bytes.len() {
        let (first, second) = bytes.split_at(cut);
        assert_eq!(
            answer_in_parts([first, second], limit, origins),
            answer,
            "cut at {cut}"
        );
    }
    assert_eq!(
        answer_in_parts(bytes.chunks(1), limit, origins),
        answer,
        "byte by byte"
    );
    answer
}

fn answer(bytes: impl AsRef<[u8]>) -> Result<Option<Granted>, Refusal> {
    answer_with(bytes, LIMIT, &[])
}

/// The answer to the example with these headers in the place of its own offer.
fn offering(headers: &str) -> Result<String, Refusal> {
    let request = EXAMPLE.replace("Sec-WebSocket-Protocol: mqtt\r\n", headers);
    Ok(answer(request)?.expect("a whole request").answer)
}

#[test]
fn the_example_of_the_rfc_gets_its_answer() {
    let granted = answer(EXAMPLE).unwrap().unwrap();
    assert_eq!(granted.answer, ANSWER);
    assert_eq!(granted.taken, EXAMPLE.len());
}

#[test]
fn a_request_that_goes_on_has_no_answer() {
    assert_eq!(answer(&EXAMPLE[..EXAMPLE.len() - 1]), Ok(None));
    assert_eq!(answer(""), Ok(None));
}

#[test]
fn the_bytes_behind_the_request_are_left_to_the_frames() {
    let granted = answer([EXAMPLE.as_bytes(), b"\x82\x80\x01\x02\x03\x04"].concat());
    let granted = granted.unwrap().unwrap();
    assert_eq!(granted.taken, EXAMPLE.len());
    assert_eq!(granted.answer, ANSWER);
}

#[test]
fn the_request_of_a_browser_opens_the_connection() {
    let request = "GET /mqtt?token=a%20b HTTP/1.1\r\n\
         Host: broker.example.com:8083\r\n\
         User-Agent: Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0\r\n\
         Accept: */*\r\n\
         Accept-Language: en-US,en;q=0.5\r\n\
         Accept-Encoding: gzip, deflate, br, zstd\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Origin: https://app.example.com\r\n\
         Sec-WebSocket-Protocol: mqtt\r\n\
         Sec-WebSocket-Extensions: permessage-deflate\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Connection: keep-alive, Upgrade\r\n\
         Cookie: name=caf\u{e9}\r\n\
         Sec-Fetch-Dest: empty\r\n\
         Sec-Fetch-Mode: websocket\r\n\
         Sec-Fetch-Site: same-site\r\n\
         Pragma: no-cache\r\n\
         Cache-Control: no-cache\r\n\
         Upgrade: websocket\r\n\r\n";
    // No extension is taken: the frames come as they are.
    assert_eq!(answer(request).unwrap().unwrap().answer, ANSWER);
}

#[test]
fn names_tokens_and_spaces_are_read_as_http_has_them() {
    let request = "GET / HTTP/1.2\r\n\
         host:a\r\n\
         UPGRADE:h2c ,\tWebSocket\t\r\n\
         connection:close,\r\n\
         Connection:,uPGRADE\r\n\
         sec-websocket-key: \t dGhlIHNhbXBsZSBub25jZQ== \r\n\
         sec-websocket-protocol:mqtt\r\n\
         content-length: 0\r\n\
         x-empty:\r\n\
         sec-websocket-version:13\r\n\r\n";
    assert_eq!(answer(request).unwrap().unwrap().answer, ANSWER);
}

/// The name that the server returns is `mqtt`, and no other (MQTT-6.0.0-4). A
/// client that offers `mqttv3.1` alone speaks MQTT 3.1.
#[test]
fn mqtt_is_taken_whatever_its_place_and_nothing_else_is() {
    for headers in [
        "Sec-WebSocket-Protocol: mqtt, mqttv3.1\r\n",
        "Sec-WebSocket-Protocol: mqttv3.1, mqtt\r\n",
        "Sec-WebSocket-Protocol: chat,mqttv3.1 ,mqtt\r\n",
        "Sec-WebSocket-Protocol: mqttv3.1\r\nSec-WebSocket-Protocol: mqtt\r\n",
        "Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Protocol: mqttv3.1\r\n",
    ] {
        assert_eq!(offering(headers).as_deref(), Ok(ANSWER), "{headers}");
    }
    for headers in [
        "",
        "Sec-WebSocket-Protocol:\r\n",
        "Sec-WebSocket-Protocol: chat\r\n",
        "Sec-WebSocket-Protocol: MQTT\r\n",
        "Sec-WebSocket-Protocol: mq\r\n",
        "Sec-WebSocket-Protocol: mqttv3.1\r\n",
        "Sec-WebSocket-Protocol: mqttv5, mqttv3.1.1\r\n",
    ] {
        assert_eq!(offering(headers), Err(Refusal::Subprotocol), "{headers}");
    }
}

#[test]
fn a_request_that_is_not_the_one_of_websocket_is_refused() {
    use Refusal::*;
    for (from, to, refusal) in [
        ("GET /chat HTTP/1.1", "POST /chat HTTP/1.1", Method),
        ("GET /chat HTTP/1.1", "HEAD /chat HTTP/1.1", Method),
        ("GET /chat HTTP/1.1", "get /chat HTTP/1.1", Method),
        ("GET /chat HTTP/1.1", "GET /chat HTTP/1.0", NotWebSocket),
        ("GET /chat HTTP/1.1", "GET /chat HTTP/2.0", HttpVersion),
        ("GET /chat HTTP/1.1", "GET /chat http/1.1", Malformed),
        ("GET /chat HTTP/1.1", "GET /chat HTTP/1.10", Malformed),
        ("GET /chat HTTP/1.1", "GET /chat", Malformed),
        ("GET /chat HTTP/1.1", "GET  HTTP/1.1", Malformed),
        ("GET /chat HTTP/1.1", "GET /a b HTTP/1.1", Malformed),
        ("GET /chat HTTP/1.1", " /chat HTTP/1.1", Malformed),
        ("GET /chat HTTP/1.1", "", Malformed),
        ("Host: server.example.com\r\n", "", NotWebSocket),
        ("Host: server.example.com", "Host:", NotWebSocket),
        ("Host:", "Host: other\r\nHost:", Malformed),
        ("Host:", "Host :", Malformed),
        ("Host:", " Host:", Malformed),
        ("Host:", ":", Malformed),
        ("Host: server.example.com", "Host", Malformed),
        ("Host: server", "Host: ser\0ver", Malformed),
        ("Host: server", "Host: ser\rver", Malformed),
        ("Host: server", "Host: ser\nver", Malformed),
        ("Upgrade: websocket\r\n", "", NotWebSocket),
        ("Upgrade: websocket", "Upgrade: websockets", NotWebSocket),
        ("Upgrade: websocket", "Upgrade: web", NotWebSocket),
        ("Connection: Upgrade\r\n", "", NotWebSocket),
        (
            "Connection: Upgrade",
            "Connection: keep-alive",
            NotWebSocket,
        ),
        ("Connection: Upgrade", "Connection: Up", NotWebSocket),
        ("Sec-WebSocket-Version: 13\r\n", "", NotWebSocket),
        ("Version: 13", "Version: 12", Version),
        ("Version: 13", "Version: 130", Version),
        ("Version: 13", "Version:", Version),
        (
            "Version: 13",
            "Version: 13\r\nSec-WebSocket-Version: 13",
            Malformed,
        ),
        (
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
            "",
            NotWebSocket,
        ),
        ("25jZQ==", "25jZQ=", NotWebSocket),
        ("25jZQ==", "25jZQQQ", NotWebSocket),
        ("25jZQ==", "25jZQAA==", NotWebSocket),
        ("25jZQ==", "25jZ-==", NotWebSocket),
        (
            "25jZQ==",
            "25jZQ==\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
            Malformed,
        ),
        ("Origin:", "Origin: http://a\r\nOrigin:", Malformed),
        ("Origin:", "Content-Length: 5\r\nOrigin:", Malformed),
        (
            "Origin:",
            "Transfer-Encoding: chunked\r\nOrigin:",
            Malformed,
        ),
    ] {
        assert!(EXAMPLE.contains(from), "{from}");
        let request = EXAMPLE.replacen(from, to, 1);
        assert_eq!(answer(request), Err(refusal), "{to:?} for {from:?}");
    }
}

#[test]
fn a_client_of_another_protocol_is_refused_at_its_first_byte() {
    // The CONNECT of MQTT, and the first record of TLS.
    assert_eq!(answer([0x10]), Err(Refusal::Malformed));
    assert_eq!(answer([0x16]), Err(Refusal::Malformed));
}

#[test]
fn a_request_holds_as_many_bytes_as_the_limit() {
    let length = EXAMPLE.len();
    let behind = [EXAMPLE.as_bytes(), &[0x82; 100]].concat();
    for bytes in [EXAMPLE.as_bytes(), &behind] {
        let granted = answer_with(bytes, length, &[]).unwrap().unwrap();
        assert_eq!(granted.taken, length);
        assert_eq!(answer_with(bytes, length - 1, &[]), Err(Refusal::TooLong));
    }
    // One that would never end.
    let endless = EXAMPLE.replace("/chat", &"/chat".repeat(100));
    assert_eq!(
        answer_with(&endless[..=length], length, &[]),
        Err(Refusal::TooLong)
    );
}

#[test]
fn only_the_origins_that_the_listener_allows_open_a_connection() {
    let origins = ["https://a.example", "http://example.com"].map(String::from);
    let with = |header: &str| {
        let request = EXAMPLE.replace("Origin: http://example.com\r\n", header);
        answer_with(request, LIMIT, &origins).map(|granted| granted.is_some())
    };
    assert_eq!(with("Origin: http://example.com\r\n"), Ok(true));
    assert_eq!(with("Origin: https://a.example\r\n"), Ok(true));
    for header in [
        "",
        "Origin:\r\n",
        "Origin: null\r\n",
        "Origin: http\r\n",
        "Origin: https://example.com\r\n",
        "Origin: http://example.com.evil.example\r\n",
    ] {
        assert_eq!(with(header), Err(Refusal::Origin), "{header}");
    }
    // Without a list, whoever asks: the origin of the example.
    assert!(answer(EXAMPLE).unwrap().is_some());
}

#[test]
fn each_refusal_is_a_whole_answer_of_http() {
    use Refusal::*;
    for (refusal, status, header) in [
        (Malformed, "400 Bad Request", ""),
        (NotWebSocket, "400 Bad Request", ""),
        (Subprotocol, "400 Bad Request", ""),
        (Origin, "403 Forbidden", ""),
        (Method, "405 Method Not Allowed", "Allow: GET\r\n"),
        (
            Version,
            "426 Upgrade Required",
            "Sec-WebSocket-Version: 13\r\n",
        ),
        (Version, "426 Upgrade Required", "Upgrade: websocket\r\n"),
        (TooLong, "431 Request Header Fields Too Large", ""),
        (HttpVersion, "505 HTTP Version Not Supported", ""),
    ] {
        let answer = refusal.answer();
        assert!(answer.starts_with(&format!("HTTP/1.1 {status}\r\n")));
        assert!(answer.contains(header), "{answer}");
        assert!(answer.contains("close\r\n"), "{answer}");
        let (head, body) = answer.split_once("\r\n\r\n").unwrap();
        assert!(head.ends_with(&format!("\r\nContent-Length: {}", body.len())));
        assert_eq!(body.contains("mqtt"), refusal == Subprotocol);
        assert_eq!(answer.matches('\n').count(), answer.matches("\r\n").count());
    }
}

/// The tests of RFC 3174, section 7.3.
#[test]
fn sha1_gives_the_digests_of_its_rfc() {
    let hex = |message: &[u8]| sha1(message).map(|byte| format!("{byte:02X}")).join(" ");
    assert_eq!(
        hex(b"abc"),
        "A9 99 3E 36 47 06 81 6A BA 3E 25 71 78 50 C2 6C 9C D0 D8 9D"
    );
    assert_eq!(
        hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "84 98 3E 44 1C 3B D2 6E BA AE 4A A1 F9 51 29 E5 E5 46 70 F1"
    );
    assert_eq!(
        hex(&[b'a'; 1_000_000]),
        "34 AA 97 3C D4 C4 DA A4 F6 1E EB 2B DB AD 27 31 65 34 01 6F"
    );
    assert_eq!(
        hex(&b"01234567".repeat(80)),
        "DE A3 56 A2 CD DD 90 C7 A7 EC ED C5 EB B5 63 93 4F 46 04 52"
    );
}

/// The tests of RFC 4648, section 10.
#[test]
fn base64_gives_the_texts_of_its_rfc() {
    for (bytes, text) in [
        ("", ""),
        ("f", "Zg=="),
        ("fo", "Zm8="),
        ("foo", "Zm9v"),
        ("foob", "Zm9vYg=="),
        ("fooba", "Zm9vYmE="),
        ("foobar", "Zm9vYmFy"),
    ] {
        assert_eq!(base64(bytes.as_bytes()), text);
    }
}
