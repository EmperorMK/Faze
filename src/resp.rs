use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};

const MAX_INLINE: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct RespError {
    pub code: String,
    pub msg: String,
}

impl RespError {
    pub fn new(code: impl Into<String>, msg: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            msg: msg.into(),
        }
    }
}

impl fmt::Display for RespError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.code, self.msg)
    }
}

#[derive(Clone, Debug)]
pub struct Command {
    pub name: String,
    pub args: Vec<Vec<u8>>,
}

pub enum ReadResult {
    Eof,
    Cmd(Command),
}

pub fn read_command<R: Read>(r: &mut BufReader<R>) -> io::Result<ReadResult> {
    let Some(line) = read_line(r, MAX_INLINE)? else {
        return Ok(ReadResult::Eof);
    };
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "resp: empty line",
        ));
    }
    match line[0] {
        b'*' => {
            let s = std::str::from_utf8(&line[1..])
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "resp: invalid utf8"))?;
            let n = parse_len(s, "*")?;
            if n <= 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "resp: empty command array",
                ));
            }
            let mut parts = Vec::with_capacity(n as usize);
            for _ in 0..n {
                parts.push(read_bulk_arg(r)?);
            }
            Ok(ReadResult::Cmd(command_from_parts(parts)))
        }
        b'+' | b'-' | b':' | b'$' => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("resp: unexpected reply type {:?} from client", line[0] as char),
        )),
        _ => {
            let s = String::from_utf8_lossy(&line);
            let parts: Vec<Vec<u8>> = s
                .split(|c| c == ' ' || c == '\t')
                .filter(|p| !p.is_empty())
                .map(|p| p.as_bytes().to_vec())
                .collect();
            if parts.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "resp: empty inline command",
                ));
            }
            Ok(ReadResult::Cmd(command_from_parts(parts)))
        }
    }
}

fn command_from_parts(mut parts: Vec<Vec<u8>>) -> Command {
    let name = String::from_utf8_lossy(&parts[0]).to_ascii_uppercase();
    let args = parts.split_off(1);
    Command { name, args }
}

fn read_bulk_arg<R: Read>(r: &mut BufReader<R>) -> io::Result<Vec<u8>> {
    let Some(line) = read_line(r, MAX_INLINE)? else {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "resp: unexpected eof",
        ));
    };
    if line.is_empty() || line[0] != b'$' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "resp: expected bulk string, got {:?}",
                line.first().copied().unwrap_or(0) as char
            ),
        ));
    }
    let s = std::str::from_utf8(&line[1..])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "resp: invalid utf8"))?;
    let n = parse_len(s, "$")?;
    if n < 0 {
        return Ok(Vec::new());
    }
    let len = n as usize;
    let mut b = vec![0u8; len + 2];
    r.read_exact(&mut b).map_err(|e| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!("resp: short bulk string: {}", e),
        )
    })?;
    if b[len] != b'\r' || b[len + 1] != b'\n' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "resp: bulk string not CRLF-terminated",
        ));
    }
    b.truncate(len);
    Ok(b)
}

fn read_line<R: Read>(r: &mut BufReader<R>, max: usize) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let n = r.read_until(b'\n', &mut line)?;
    if n == 0 {
        return Ok(None);
    }
    if line.len() > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("resp: inline command exceeds {} bytes", max),
        ));
    }
    if line.len() < 2 || line[line.len() - 2] != b'\r' || line[line.len() - 1] != b'\n' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "resp: line not CRLF-terminated",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(Some(line))
}

fn parse_len(s: &str, kind: &str) -> io::Result<isize> {
    if s.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("resp: missing {} length", kind),
        ));
    }
    let bytes = s.as_bytes();
    let mut n: isize = 0;
    let mut neg = false;
    for (i, &c) in bytes.iter().enumerate() {
        if c == b'-' && i == 0 {
            neg = true;
        } else if c.is_ascii_digit() {
            n = n * 10 + (c - b'0') as isize;
            if n > 512 * 1024 * 1024 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("resp: {} length too large", kind),
                ));
            }
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("resp: invalid {} length {:?}", kind, s),
            ));
        }
    }
    if neg {
        n = -n;
    }
    if kind == "*" && n < -1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("resp: invalid array length {}", n),
        ));
    }
    Ok(n)
}

#[inline]
pub fn write_simple<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    write!(w, "+{}\r\n", s)
}

#[inline]
pub fn write_error<W: Write>(w: &mut W, code: &str, msg: &str) -> io::Result<()> {
    write!(w, "-{} {}\r\n", code, msg)
}

#[inline]
pub fn write_int<W: Write>(w: &mut W, n: i64) -> io::Result<()> {
    write!(w, ":{}\r\n", n)
}

#[inline]
pub fn write_bulk<W: Write>(w: &mut W, b: &[u8]) -> io::Result<()> {
    write!(w, "${}\r\n", b.len())?;
    w.write_all(b)?;
    w.write_all(b"\r\n")
}

#[inline]
pub fn write_null<W: Write>(w: &mut W) -> io::Result<()> {
    w.write_all(b"$-1\r\n")
}

#[inline]
pub fn write_array_header<W: Write>(w: &mut W, n: usize) -> io::Result<()> {
    write!(w, "*{}\r\n", n)
}

#[inline]
pub fn write_null_array<W: Write>(w: &mut W) -> io::Result<()> {
    w.write_all(b"*-1\r\n")
}

#[inline]
pub fn write_bulk_str<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    write_bulk(w, s.as_bytes())
}
