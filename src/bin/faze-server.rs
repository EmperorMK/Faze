use std::net::TcpListener;
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::process;
use std::sync::atomic::{AtomicI32, Ordering as AtomOrd};

use faze::server::{load_encryption_key, Server};
use faze::{Options, DB};

static SIG_PIPE_WR: AtomicI32 = AtomicI32::new(-1);

extern "C" fn on_signal(_sig: libc::c_int) {
    let fd = SIG_PIPE_WR.load(AtomOrd::Relaxed);
    if fd >= 0 {
        let b: u8 = 1;
        unsafe {
            let _ = libc::write(fd, &b as *const u8 as *const libc::c_void, 1);
        }
    }
}

fn usage() -> ! {
    eprint!(
        "faze-server - a TCP server for faze speaking the RESP2 wire protocol

  faze-server --dir DIR [--addr ADDR] [--nosync] [--password PASS]
              [--profile PRESET] [--keyfile FILE | FAZE_MASTER_KEY env]

  Connect with any Redis client: redis-cli works out of the box, and
  every language with a redis client library talks to faze over this
  socket. See README, \"TCP server (RESP2)\", for the supported command
  subset.
"
    );
    process::exit(2);
}

fn fatal<E: std::fmt::Display>(err: E) -> ! {
    eprintln!("error: {}", err);
    process::exit(1);
}

struct CliFlags {
    dir: String,
    addr: String,
    nosync: bool,
    profile: String,
    keyfile: String,
    keyenv: String,
    keyenv_explicit: bool,
    password: String,
}

fn parse_flags() -> CliFlags {
    let mut cfg = CliFlags {
        dir: "faze-data".to_string(),
        addr: "127.0.0.1:6379".to_string(),
        nosync: false,
        profile: String::new(),
        keyfile: String::new(),
        keyenv: "FAZE_MASTER_KEY".to_string(),
        keyenv_explicit: false,
        password: String::new(),
    };
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        let a = &raw[i];
        if a == "--" {
            break;
        }
        if !a.starts_with('-') || a == "-" {
            break;
        }
        let trimmed = a.trim_start_matches('-');
        let (name, eq_val) = match trimmed.split_once('=') {
            Some((k, v)) => (k, Some(v.to_string())),
            None => (trimmed, None),
        };
        match name {
            "h" | "help" => usage(),
            "nosync" => {
                cfg.nosync = match eq_val {
                    Some(v) => v == "true" || v == "1" || v == "t" || v == "T",
                    None => true,
                };
            }
            "dir" | "addr" | "profile" | "keyfile" | "keyenv" | "password" => {
                let val = if let Some(v) = eq_val {
                    v
                } else {
                    i += 1;
                    if i >= raw.len() {
                        eprintln!("flag needs an argument: -{}", name);
                        usage();
                    }
                    raw[i].clone()
                };
                match name {
                    "dir" => cfg.dir = val,
                    "addr" => cfg.addr = val,
                    "profile" => cfg.profile = val,
                    "keyfile" => cfg.keyfile = val,
                    "keyenv" => {
                        cfg.keyenv = val;
                        cfg.keyenv_explicit = true;
                    }
                    "password" => cfg.password = val,
                    _ => unreachable!(),
                }
            }
            _ => usage(),
        }
        i += 1;
    }
    cfg
}

fn main() {
    let flags = parse_flags();
    let enc_cfg = match load_encryption_key(
        &flags.keyfile,
        &flags.keyenv,
        flags.keyenv_explicit,
    ) {
        Ok(c) => c,
        Err(e) => fatal(e),
    };

    let mut opts = Options {
        dir: PathBuf::from(&flags.dir),
        no_sync: flags.nosync,
        encryption: enc_cfg,
        ..Default::default()
    };
    if !flags.profile.is_empty() {
        if let Err(e) = opts.apply_profile_name(&flags.profile) {
            fatal(e);
        }
    }

    let database = match DB::open(opts) {
        Ok(db) => db,
        Err(e) => fatal(e),
    };

    let srv = Server::new(database.clone(), flags.password, flags.dir.clone());
    let lis = match TcpListener::bind(&flags.addr) {
        Ok(l) => l,
        Err(e) => fatal(e),
    };
    let bound = match lis.local_addr() {
        Ok(a) => a.to_string(),
        Err(_) => flags.addr.clone(),
    };
    println!("listening on {} (dir {})", bound, flags.dir);

    let lis_fd = lis.as_raw_fd();
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } == 0 {
        let rd = fds[0];
        let wr = fds[1];
        SIG_PIPE_WR.store(wr, AtomOrd::SeqCst);
        unsafe {
            let mut sa: libc::sigaction = std::mem::zeroed();
            sa.sa_sigaction = on_signal as *const () as usize;
            sa.sa_flags = 0;
            libc::sigemptyset(&mut sa.sa_mask);
            libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
            libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        }
        std::thread::spawn(move || {
            let mut buf = [0u8; 1];
            unsafe {
                let _ = libc::read(rd, buf.as_mut_ptr() as *mut libc::c_void, 1);
                let _ = libc::shutdown(lis_fd, libc::SHUT_RDWR);
                let _ = libc::close(rd);
                let _ = libc::close(wr);
            }
        });
    }

    if let Err(e) = srv.serve(lis) {
        fatal(e);
    }
    if let Err(e) = database.close() {
        fatal(e);
    }
}
