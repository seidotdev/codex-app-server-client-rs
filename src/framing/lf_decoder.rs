//! LF-only (`0x0A`) `BytesMut` frame decoder: 64 MiB cap, 100 pre-handshake stray lines, raw `wire_seq` stamping.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "first caller is the connection reader (ticket 05)"
    )
)]

use bytes::{Bytes, BytesMut};

use crate::error::TransportFailureKind;

/// Default `max_frame_bytes`: a longer line closes the connection.
pub(crate) const DEFAULT_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Size of the stdout reads the decoder expects, and of a fresh buffer.
pub(crate) const READ_CHUNK_BYTES: usize = 64 * 1024;
/// An empty buffer with more spare capacity than this is swapped for a fresh one.
const RECLAIM_ABOVE_BYTES: usize = 256 * 1024;
/// Non-JSON stdout lines tolerated in a row before the `InitializeResponse`.
const MAX_CONSECUTIVE_STRAY_LINES: usize = 100;

/// One LF-terminated line from the server's stdout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Line {
    /// A line whose first non-whitespace byte is `{`, stamped in wire order from 1.
    Frame { wire_seq: u64, bytes: Bytes },
    /// A non-JSON line tolerated before the handshake (wrapper banners). Never log its bytes.
    Stray(Bytes),
}

pub(crate) struct LfDecoder {
    /// The unterminated line so far; never longer than `max_frame_bytes`.
    buf: BytesMut,
    max_frame_bytes: usize,
    last_wire_seq: u64,
    consecutive_stray_lines: usize,
    handshake_done: bool,
}

impl LfDecoder {
    pub(crate) fn new(max_frame_bytes: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(READ_CHUNK_BYTES),
            max_frame_bytes,
            last_wire_seq: 0,
            consecutive_stray_lines: 0,
            handshake_done: false,
        }
    }

    /// Ends stray tolerance: from now on any non-JSON line is a `ProtocolViolation`.
    pub(crate) fn handshake_done(&mut self) {
        self.handshake_done = true;
    }

    /// Returns the next JSON frame or tolerated stray line, consuming `input` through its LF, or
    /// buffers all of `input` and returns `None`. Call it until `None` for each read chunk, and
    /// call `handshake_done` as soon as the `InitializeResponse` frame settles.
    ///
    /// Frames are not parsed here: the caller turns a frame that fails to parse into a
    /// `ProtocolViolation`. `FrameTooLarge::observed_bytes` is a lower bound, because reading stops
    /// at the cap.
    pub(crate) fn decode(
        &mut self,
        input: &mut &[u8],
    ) -> Result<Option<Line>, TransportFailureKind> {
        while let Some(line) = self.next_line(input)? {
            // Ported from T3 protocol.ts: blank lines are skipped, a frame resets the stray count,
            // and the 101st consecutive stray line fails.
            match line.trim_ascii_start().first() {
                None => continue,
                Some(b'{') => {
                    self.consecutive_stray_lines = 0;
                    self.last_wire_seq += 1;
                    return Ok(Some(Line::Frame {
                        wire_seq: self.last_wire_seq,
                        bytes: line,
                    }));
                }
                Some(_) => {
                    self.consecutive_stray_lines += 1;
                    if self.handshake_done
                        || self.consecutive_stray_lines > MAX_CONSECUTIVE_STRAY_LINES
                    {
                        return Err(TransportFailureKind::ProtocolViolation);
                    }
                    return Ok(Some(Line::Stray(line)));
                }
            }
        }
        Ok(None)
    }

    fn next_line(&mut self, input: &mut &[u8]) -> Result<Option<Bytes>, TransportFailureKind> {
        let lf = input.iter().position(|&b| b == b'\n');
        let line_part = &input[..lf.unwrap_or(input.len())];
        // Ported from Paseo provider-line-reader.ts: check the cap before retaining any byte.
        let observed_bytes = self.buf.len() + line_part.len();
        if observed_bytes > self.max_frame_bytes {
            return Err(TransportFailureKind::FrameTooLarge {
                limit_bytes: self.max_frame_bytes,
                observed_bytes,
            });
        }
        self.append(line_part);
        let Some(lf) = lf else {
            *input = &[];
            return Ok(None);
        };
        *input = &input[lf + 1..];
        let mut line = self.buf.split();
        if self.buf.capacity() > RECLAIM_ABOVE_BYTES {
            self.buf = BytesMut::with_capacity(READ_CHUNK_BYTES);
        }
        // Ported from Paseo provider-line-reader.ts: strip one trailing CR.
        if line.last() == Some(&b'\r') {
            line.truncate(line.len() - 1);
        }
        Ok(Some(line.freeze()))
    }

    /// Grows `buf` by hand: `BytesMut`'s own doubling can allocate past the cap while an earlier
    /// frame still shares the allocation.
    fn append(&mut self, bytes: &[u8]) {
        let needed = self.buf.len() + bytes.len();
        if needed > self.buf.capacity() {
            let capacity = needed
                .max(self.buf.capacity() * 2)
                .max(READ_CHUNK_BYTES)
                .min(self.max_frame_bytes);
            let mut grown = BytesMut::with_capacity(capacity);
            grown.extend_from_slice(&self.buf);
            self.buf = grown;
        }
        self.buf.extend_from_slice(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(wire_seq: u64, bytes: &str) -> Line {
        Line::Frame {
            wire_seq,
            bytes: Bytes::copy_from_slice(bytes.as_bytes()),
        }
    }

    /// Feeds `stream` in `chunk`-byte reads and collects every line until the first error.
    fn decode_in_chunks(
        decoder: &mut LfDecoder,
        stream: &[u8],
        chunk: usize,
        lines: &mut Vec<Line>,
    ) -> Result<(), TransportFailureKind> {
        for mut input in stream.chunks(chunk) {
            while let Some(line) = decoder.decode(&mut input)? {
                lines.push(line);
            }
        }
        Ok(())
    }

    fn decode_all(stream: &[u8], chunk: usize) -> Vec<Line> {
        let mut lines = Vec::new();
        decode_in_chunks(
            &mut LfDecoder::new(DEFAULT_MAX_FRAME_BYTES),
            stream,
            chunk,
            &mut lines,
        )
        .expect("stream decodes");
        lines
    }

    #[test]
    fn one_byte_and_64_kib_reads_yield_identical_wire_seq_and_frames() {
        let big = format!(
            r#"{{"id":2,"result":{{"text":"{}"}}}}"#,
            "x".repeat(200 * 1024)
        );
        let stream =
            format!("{{\"id\":1,\"result\":{{}}}}\n{big}\n{{\"method\":\"turn/started\"}}\n");

        let expected = vec![
            frame(1, r#"{"id":1,"result":{}}"#),
            frame(2, &big),
            frame(3, r#"{"method":"turn/started"}"#),
        ];
        assert_eq!(decode_all(stream.as_bytes(), 1), expected);
        assert_eq!(decode_all(stream.as_bytes(), READ_CHUNK_BYTES), expected);
    }

    // Vector from Paseo app-server-transport.test.ts: raw U+2028, U+2029 and U+0085 inside one message.
    #[test]
    fn unicode_line_separators_never_split_a_frame_and_one_trailing_cr_is_stripped() {
        let stream =
            "{\"text\":\"a\u{2028}b\u{2029}c\u{85}d\"}\r\n{\"id\":2,\"result\":\"\r\"}\r\r\n";
        assert_eq!(
            decode_all(stream.as_bytes(), 1),
            vec![
                frame(1, "{\"text\":\"a\u{2028}b\u{2029}c\u{85}d\"}"),
                frame(2, "{\"id\":2,\"result\":\"\r\"}\r"),
            ]
        );
    }

    // Vector from T3 protocol.test.ts: `"not json\n".repeat(101)` fails.
    #[test]
    fn hundred_stray_lines_pass_before_handshake_and_the_101st_fails() {
        let banners = "codex wrapper banner\r\n".repeat(100);
        // Blank lines are not stray, and a frame resets the consecutive count.
        let stream = format!("{banners}\n \r\n{{\"id\":0,\"result\":{{}}}}\n{banners}");
        let lines = decode_all(stream.as_bytes(), READ_CHUNK_BYTES);
        assert_eq!(lines.len(), 201);
        assert_eq!(
            lines[0],
            Line::Stray(Bytes::from_static(b"codex wrapper banner"))
        );
        assert_eq!(lines[100], frame(1, r#"{"id":0,"result":{}}"#));

        let mut lines = Vec::new();
        let result = decode_in_chunks(
            &mut LfDecoder::new(DEFAULT_MAX_FRAME_BYTES),
            "not json\n".repeat(101).as_bytes(),
            READ_CHUNK_BYTES,
            &mut lines,
        );
        assert_eq!(result, Err(TransportFailureKind::ProtocolViolation));
        assert_eq!(lines.len(), 100);
    }

    #[test]
    fn any_non_json_line_after_handshake_is_a_protocol_violation() {
        let mut decoder = LfDecoder::new(DEFAULT_MAX_FRAME_BYTES);
        let mut lines = Vec::new();
        let handshake = b"banner\n{\"id\":0,\"result\":{}}\n";
        decode_in_chunks(&mut decoder, handshake, READ_CHUNK_BYTES, &mut lines).unwrap();
        decoder.handshake_done();

        let after = b"  {\"method\":\"x\"}\nWARNING: late banner\n";
        let result = decode_in_chunks(&mut decoder, after, READ_CHUNK_BYTES, &mut lines);
        assert_eq!(result, Err(TransportFailureKind::ProtocolViolation));
        assert_eq!(lines.last(), Some(&frame(2, r#"  {"method":"x"}"#)));
    }

    #[test]
    fn a_65_mib_line_fails_at_the_cap_and_the_buffer_never_grows_past_it() {
        let mut stream = b"{\"id\":1,\"result\":{}}\n".to_vec();
        stream.resize(stream.len() + 65 * 1024 * 1024, b'x');
        let mut decoder = LfDecoder::new(DEFAULT_MAX_FRAME_BYTES);
        // `lines` holds the first frame, so its allocation stays shared while the long line grows.
        let mut lines = Vec::new();
        let failure = stream.chunks(READ_CHUNK_BYTES).find_map(|chunk| {
            let result = decode_in_chunks(&mut decoder, chunk, READ_CHUNK_BYTES, &mut lines);
            assert!(decoder.buf.capacity() <= DEFAULT_MAX_FRAME_BYTES);
            result.err()
        });

        // The first read carries 65,515 line bytes after the 21-byte frame; the 1,025th read would pass the cap.
        assert_eq!(
            failure,
            Some(TransportFailureKind::FrameTooLarge {
                limit_bytes: DEFAULT_MAX_FRAME_BYTES,
                observed_bytes: 65_515 + 1024 * READ_CHUNK_BYTES,
            })
        );
        assert_eq!(lines, vec![frame(1, r#"{"id":1,"result":{}}"#)]);
    }

    #[test]
    fn a_large_frame_does_not_leave_its_capacity_pinned_in_the_buffer() {
        let big = format!(r#"{{"id":1,"result":"{}"}}"#, "x".repeat(600 * 1024));
        let mut decoder = LfDecoder::new(DEFAULT_MAX_FRAME_BYTES);
        let mut lines = Vec::new();
        let stream = format!("{big}\n");
        decode_in_chunks(
            &mut decoder,
            stream.as_bytes(),
            READ_CHUNK_BYTES,
            &mut lines,
        )
        .unwrap();
        assert_eq!(lines, vec![frame(1, &big)]);
        assert!(decoder.buf.capacity() <= READ_CHUNK_BYTES);
    }

    #[test]
    fn a_frame_of_exactly_max_frame_bytes_passes() {
        let mut decoder = LfDecoder::new(8);
        let mut lines = Vec::new();
        decode_in_chunks(&mut decoder, b"{\"a\":12}\n", 1, &mut lines).unwrap();
        assert_eq!(lines, vec![frame(1, r#"{"a":12}"#)]);

        let result = decode_in_chunks(&mut decoder, b"{\"a\":123}\n", 1, &mut lines);
        assert_eq!(
            result,
            Err(TransportFailureKind::FrameTooLarge {
                limit_bytes: 8,
                observed_bytes: 9,
            })
        );
    }
}
