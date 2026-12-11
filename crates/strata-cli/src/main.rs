//! `strata-cli`: reads and writes keys on a Strata server, and administers it.
//!
//! Keys and values are taken as raw bytes, so they need not be UTF-8. Exit status: 0 on
//! success, 1 if `get` finds no value or `cas` finds another value than expected, 2 on
//! any error.
//!
//! `scan` prints one pair per line, the key and the value separated by a tab. Bytes that
//! are not printable ASCII, and tabs, newlines and backslashes, are written as `\xNN`, so
//! every line holds exactly one pair.
//!
//! Given several addresses, or one that belongs to a cluster, the client finds the leader:
//! it follows the redirect a member that is not the leader answers with, and while an
//! election is in progress it retries every address until the timeout.

use std::collections::VecDeque;
use std::error::Error;
use std::ffi::OsString;
use std::io::{self, IsTerminal, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use strata_protocol::{
    CasOutcome, Client, ClientError, ConnectOptions, MAX_FRAME_LEN, MAX_SCAN_LIMIT,
};

/// Pause before retrying every address while a cluster has no leader.
const ELECTION_RETRY: Duration = Duration::from_millis(100);
/// Redirects followed before giving up, in case members disagree about the leader.
const MAX_REDIRECTS: u32 = 16;

/// Command-line client for a Strata server.
#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    /// Server address, as host:port. For a cluster, list some or all members separated by
    /// commas; the client finds the leader.
    #[arg(
        short,
        long,
        env = "STRATA_ADDR",
        default_value = "127.0.0.1:7379",
        value_delimiter = ','
    )]
    addr: Vec<String>,

    /// Seconds to wait for the server, connection included.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    timeout: u64,

    /// Connects with TLS, checking the server's certificate against the authorities in
    /// this PEM file.
    #[arg(long, env = "STRATA_TLS_CA")]
    tls_ca: Option<PathBuf>,

    /// The server's access token. Best passed in the environment.
    #[arg(long, env = "STRATA_TOKEN", hide_env_values = true)]
    token: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Subcommand)]
enum Command {
    /// Checks that the server answers, and prints the round-trip time.
    Ping,
    /// Prints the value stored under KEY. Exits with status 1 if there is none.
    Get {
        /// The key to read.
        key: OsString,
    },
    /// Stores VALUE under KEY, replacing any previous value.
    Put {
        /// The key to write.
        key: OsString,
        /// The value to store. Read from standard input if omitted.
        value: Option<OsString>,
    },
    /// Removes KEY. Removing a key that does not exist is not an error.
    Delete {
        /// The key to remove.
        key: OsString,
    },
    /// Stores VALUE under KEY, or removes it with --delete, only if KEY holds the value
    /// given with --expect, or is absent with --absent; in one atomic step. Otherwise
    /// writes nothing, prints what KEY holds, and exits with status 1.
    Cas {
        /// The key to write.
        key: OsString,
        /// The value to store.
        #[arg(required_unless_present = "delete")]
        value: Option<OsString>,
        /// The value KEY must hold.
        #[arg(long, required_unless_present = "absent")]
        expect: Option<OsString>,
        /// KEY must hold no value.
        #[arg(long, conflicts_with = "expect")]
        absent: bool,
        /// Remove KEY instead of storing a value.
        #[arg(long, conflicts_with = "value")]
        delete: bool,
    },
    /// Lists keys and values in key order: from START (included) to END (excluded), or
    /// every key that starts with PREFIX.
    Scan {
        /// The first key to list.
        #[arg(long, conflicts_with = "prefix")]
        start: Option<OsString>,
        /// List keys before this one.
        #[arg(long, conflicts_with = "prefix")]
        end: Option<OsString>,
        /// List the keys that start with this.
        #[arg(long)]
        prefix: Option<OsString>,
        /// Most pairs to list.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        limit: Option<u64>,
        /// Print only the keys.
        #[arg(long)]
        keys_only: bool,
    },
    /// Prints the server's state: its role in the cluster, log indexes, connections and
    /// cache counters.
    Status,
    /// Lists, adds or removes cluster members. Changes go to the leader, one at a time.
    Member {
        #[command(subcommand)]
        command: MemberCommand,
    },
    /// Writes a consistent copy of the server's database to NAME in its backup directory.
    Checkpoint {
        /// Name of the directory: letters, digits, '.', '_' and '-'.
        name: String,
    },
}

#[derive(Debug, Clone, Subcommand)]
enum MemberCommand {
    /// Prints each member's id and address, as the server sees them.
    List,
    /// Adds node ID, reachable at ADDR. Start it with `strata --join` first.
    Add {
        /// The new member's id.
        id: u64,
        /// Its address, as host:port.
        addr: String,
    },
    /// Removes node ID.
    Remove {
        /// The member to remove.
        id: u64,
    },
}

/// What the command found, when it did not fail.
enum Outcome {
    Done,
    NotFound,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(args) {
        Ok(Outcome::Done) => ExitCode::SUCCESS,
        Ok(Outcome::NotFound) => ExitCode::from(1),
        Err(err) => {
            eprintln!("strata-cli: {err}");
            ExitCode::from(2)
        }
    }
}

fn run(args: Args) -> Result<Outcome, Box<dyn Error>> {
    // Read before connecting, so a slow pipe does not count against the timeout.
    let stdin_value = match &args.command {
        Command::Put { value: None, .. } => Some(read_stdin()?),
        _ => None,
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let limit = Duration::from_secs(args.timeout);
    let mut options = ConnectOptions::new();
    if let Some(ca) = &args.tls_ca {
        options = options.tls(strata_protocol::tls::client_config(ca)?);
    }
    if let Some(token) = &args.token {
        options = options.token(token.as_bytes());
    }
    runtime.block_on(async move {
        tokio::time::timeout(
            limit,
            find_and_execute(&args.addr, &options, &args.command, stdin_value),
        )
        .await
        .map_err(|_| format!("no answer from the server within {} s", limit.as_secs()))?
    })
}

/// Runs `command` on the first address that serves it, following redirects to a leader.
async fn find_and_execute(
    addrs: &[String],
    options: &ConnectOptions,
    command: &Command,
    stdin_value: Option<Vec<u8>>,
) -> Result<Outcome, Box<dyn Error>> {
    let mut queue: VecDeque<String> = addrs.iter().cloned().collect();
    let mut redirects = 0;
    let mut no_leader = false;
    let mut last_error = String::new();
    loop {
        let Some(addr) = queue.pop_front() else {
            if !no_leader {
                return Err(last_error.into());
            }
            // Some member is up but knows no leader yet: an election is in progress.
            tokio::time::sleep(ELECTION_RETRY).await;
            queue.extend(addrs.iter().cloned());
            no_leader = false;
            continue;
        };
        let mut client = match Client::connect_with(&addr, options).await {
            Ok(client) => client,
            Err(err) => {
                last_error = format!("cannot connect to {addr}: {err}");
                continue;
            }
        };
        match execute(&mut client, command, stdin_value.as_deref()).await {
            Ok(outcome) => return Ok(outcome),
            Err(ExecuteError::Client(ClientError::NotLeader {
                leader: Some(leader),
            })) => {
                redirects += 1;
                if redirects > MAX_REDIRECTS {
                    return Err(format!("gave up after {MAX_REDIRECTS} redirects").into());
                }
                last_error = format!("{addr} redirected to {leader}, which did not answer");
                queue.push_front(leader);
            }
            Err(ExecuteError::Client(ClientError::NotLeader { leader: None })) => {
                last_error = format!("{addr} knows no leader");
                no_leader = true;
            }
            Err(ExecuteError::Client(err) | ExecuteError::Interrupted(err)) => {
                return Err(err.into());
            }
            Err(ExecuteError::Output(err)) => return Err(err.into()),
        }
    }
}

/// Why a command failed: the server, or writing its result.
enum ExecuteError {
    Client(ClientError),
    /// The server failed after part of the result was printed: retrying elsewhere would
    /// print it twice.
    Interrupted(ClientError),
    Output(io::Error),
}

impl From<ClientError> for ExecuteError {
    fn from(err: ClientError) -> Self {
        ExecuteError::Client(err)
    }
}

impl From<io::Error> for ExecuteError {
    fn from(err: io::Error) -> Self {
        ExecuteError::Output(err)
    }
}

async fn execute(
    client: &mut Client,
    command: &Command,
    stdin_value: Option<&[u8]>,
) -> Result<Outcome, ExecuteError> {
    let mut stdout = io::stdout().lock();
    match command {
        Command::Ping => {
            let start = Instant::now();
            client.ping().await?;
            let elapsed = start.elapsed();
            writeln!(stdout, "pong in {:.2} ms", elapsed.as_secs_f64() * 1000.0)?;
        }
        Command::Get { key } => {
            let Some(value) = client.get(key.as_bytes()).await? else {
                eprintln!("(not found)");
                return Ok(Outcome::NotFound);
            };
            stdout.write_all(&value)?;
            // Values are printed byte for byte; a newline only helps people reading them.
            if stdout.is_terminal() {
                stdout.write_all(b"\n")?;
            }
        }
        Command::Put { key, value } => {
            let value = match value {
                Some(value) => value.as_bytes(),
                None => stdin_value.unwrap_or_default(),
            };
            client.put(key.as_bytes(), value).await?;
            writeln!(stdout, "OK")?;
        }
        Command::Delete { key } => {
            client.delete(key.as_bytes()).await?;
            writeln!(stdout, "OK")?;
        }
        Command::Cas {
            key, value, expect, ..
        } => {
            let expected = expect.as_ref().map(|expect| expect.as_bytes());
            let value = value.as_ref().map(|value| value.as_bytes());
            return cas(client, key.as_bytes(), expected, value, &mut stdout).await;
        }
        Command::Scan {
            start,
            end,
            prefix,
            limit,
            keys_only,
        } => {
            let (start, end) = match prefix {
                Some(prefix) => (prefix.as_bytes().to_vec(), prefix_end(prefix.as_bytes())),
                None => (
                    start
                        .as_ref()
                        .map(|key| key.as_bytes().to_vec())
                        .unwrap_or_default(),
                    end.as_ref().map(|key| key.as_bytes().to_vec()),
                ),
            };
            scan(client, &mut stdout, start, end, *limit, *keys_only).await?;
        }
        Command::Status => {
            let fields = client.status().await?;
            let width = fields.iter().map(|(name, _)| name.len()).max().unwrap_or(0);
            for (name, value) in fields {
                writeln!(stdout, "{name:width$}  {value}")?;
            }
        }
        Command::Member { command } => match command {
            MemberCommand::List => {
                let fields = client.status().await?;
                let Some((_, members)) = fields.iter().find(|(name, _)| name == "members") else {
                    return Err(ExecuteError::Client(ClientError::Protocol(
                        "the server is not a cluster member".to_owned(),
                    )));
                };
                for member in members.split(',').filter(|member| !member.is_empty()) {
                    let (id, addr) = member.split_once('=').unwrap_or((member, ""));
                    writeln!(stdout, "{id}\t{addr}")?;
                }
            }
            MemberCommand::Add { id, addr } => {
                client.add_member(*id, addr).await?;
                writeln!(stdout, "OK")?;
            }
            MemberCommand::Remove { id } => {
                client.remove_member(*id).await?;
                writeln!(stdout, "OK")?;
            }
        },
        Command::Checkpoint { name } => {
            client.checkpoint(name).await?;
            writeln!(stdout, "OK")?;
        }
    }
    stdout.flush()?;
    Ok(Outcome::Done)
}

/// Prints the pairs from `start` to `end`, page by page.
/// Runs `cas`: prints OK, or what the key holds instead and finds nothing written.
async fn cas(
    client: &mut Client,
    key: &[u8],
    expected: Option<&[u8]>,
    value: Option<&[u8]>,
    stdout: &mut impl Write,
) -> Result<Outcome, ExecuteError> {
    match client.compare_and_set(key, expected, value).await? {
        CasOutcome::Swapped => {
            writeln!(stdout, "OK")?;
            Ok(Outcome::Done)
        }
        CasOutcome::Mismatch(current) => {
            let mut text = b"strata-cli: not written: the key holds ".to_vec();
            match current {
                Some(current) => escape(&current, &mut text),
                None => text.extend_from_slice(b"no value"),
            }
            text.push(b'\n');
            io::stderr().write_all(&text)?;
            Ok(Outcome::NotFound)
        }
    }
}

async fn scan(
    client: &mut Client,
    out: &mut impl Write,
    mut start: Vec<u8>,
    end: Option<Vec<u8>>,
    limit: Option<u64>,
    keys_only: bool,
) -> Result<(), ExecuteError> {
    let mut left = limit.unwrap_or(u64::MAX);
    let mut printed = false;
    let mut line = Vec::new();
    while left > 0 {
        let page = u32::try_from(left.min(u64::from(MAX_SCAN_LIMIT))).expect("capped");
        let (pairs, next) = match client.scan(&start, end.as_deref(), page).await {
            Ok(answer) => answer,
            Err(err) if printed => return Err(ExecuteError::Interrupted(err)),
            Err(err) => return Err(err.into()),
        };
        for (key, value) in pairs {
            line.clear();
            escape(&key, &mut line);
            if !keys_only {
                line.push(b'\t');
                escape(&value, &mut line);
            }
            line.push(b'\n');
            out.write_all(&line)?;
            printed = true;
            left -= 1;
        }
        match next {
            Some(next) => start = next,
            None => break,
        }
    }
    Ok(())
}

/// The first key after every key that starts with `prefix`, or `None` if there is none.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Appends `bytes` with everything but printable ASCII written as `\xNN`.
fn escape(bytes: &[u8], out: &mut Vec<u8>) {
    for &byte in bytes {
        if (byte.is_ascii_graphic() && byte != b'\\') || byte == b' ' {
            out.push(byte);
        } else {
            out.extend_from_slice(format!("\\x{byte:02x}").as_bytes());
        }
    }
}

/// Reads all of standard input, refusing more than fits in one request.
fn read_stdin() -> Result<Vec<u8>, Box<dyn Error>> {
    let limit = u64::from(MAX_FRAME_LEN);
    let mut value = Vec::new();
    io::stdin().lock().take(limit + 1).read_to_end(&mut value)?;
    if value.len() as u64 > limit {
        return Err(format!("standard input holds more than {limit} bytes").into());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_end_after_their_last_key() {
        assert_eq!(prefix_end(b"ab"), Some(b"ac".to_vec()));
        assert_eq!(prefix_end(b"a\xff"), Some(b"b".to_vec()));
        assert_eq!(prefix_end(b"\xff\xff"), None);
        assert_eq!(prefix_end(b""), None);
    }

    #[test]
    fn escaping_keeps_one_pair_per_line() {
        let mut out = Vec::new();
        escape(b"a b\tc\n\\\x00\xff", &mut out);
        assert_eq!(out, b"a b\\x09c\\x0a\\x5c\\x00\\xff");
    }
}
