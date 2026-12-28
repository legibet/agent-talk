mod agents;
mod mcp;
mod model;
mod ops;
mod store;

use agents::history::ReadQuery;
use agents::{Settings, TurnRef, Wait};
use clap::{Args, Parser, Subcommand};
use model::{Approval, Caller, CallerKind, Outcome, Receipt, Role, Turn, TurnStatus};
use ops::{
    DEFAULT_TIMEOUT, FirstArgs, ForkArgs, LsArgs, Models, ModelsArgs, NewArgs, Read, ReadArgs,
    SendArgs, Sessions, Status, StopArgs, WaitArgs, env_var, pinned_caller,
};
use serde::Serialize;
use serde_json::json;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use store::Store;

#[derive(Parser)]
#[command(
    name = "agent-talk",
    version,
    about = "Send messages to agent sessions and read the replies",
    after_help = "Exit codes: 0 ok, 2 refused or invalid arguments, 3 timeout or signal (outcome unknown), 4 transport failure.\n\nEnvironment:\n  AGENT_TALK_HOME  Directory of agent-talk's own state, an absolute path [default: ~/.agent-talk]"
)]
struct Cli {
    /// Print JSON instead of text.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

/// Who is sending.
#[derive(Args)]
struct SenderOpts {
    /// Handle of the sending session (agent:id); default: AGENT_TALK_CALLER or the
    /// session the shell runs in, if known.
    #[arg(long)]
    from: Option<String>,
}

/// Initial model, effort and permissions for `new`.
#[derive(Args)]
struct NewSettingsOpts {
    /// Model ID as listed by models; default: the agent's setting.
    #[arg(long)]
    model: Option<String>,
    /// Reasoning effort for the model (listed by models where available); default: the
    /// agent's setting.
    #[arg(long)]
    effort: Option<String>,
    /// Allow file edits, commands and network access without approval prompts; default:
    /// the agent's non-interactive permissions.
    #[arg(long)]
    full_access: bool,
}

impl NewSettingsOpts {
    fn settings(self) -> Settings {
        Settings {
            model: self.model,
            effort: self.effort,
            full_access: self.full_access,
        }
    }
}

/// Initial model, effort and permissions for `fork`.
#[derive(Args)]
struct ForkSettingsOpts {
    /// Model ID as listed by models; default: the source's model (the agent's setting on
    /// codex).
    #[arg(long)]
    model: Option<String>,
    /// Reasoning effort for the model (listed by models where available); default: the
    /// source's effort on grok and pi, and on opencode and vibe without --model;
    /// otherwise the agent's setting.
    #[arg(long)]
    effort: Option<String>,
    /// Allow file edits, commands and network access without approval prompts; default:
    /// the agent's non-interactive permissions (not inherited from the source).
    #[arg(long)]
    full_access: bool,
}

impl ForkSettingsOpts {
    fn settings(self) -> Settings {
        Settings {
            model: self.model,
            effort: self.effort,
            full_access: self.full_access,
        }
    }
}

/// Settings changes for `send`.
#[derive(Args)]
struct SendSettingsOpts {
    /// Set the session's model (sessions started by agent-talk only, not with --steer);
    /// default: unchanged.
    #[arg(long)]
    model: Option<String>,
    /// Set the session's reasoning effort (sessions started by agent-talk only, not with
    /// --steer); default: unchanged.
    #[arg(long)]
    effort: Option<String>,
    /// Enable full access on the session (sessions started by agent-talk only, not with
    /// --steer); default: unchanged.
    #[arg(long)]
    full_access: bool,
}

impl SendSettingsOpts {
    fn settings(self) -> Settings {
        Settings {
            model: self.model,
            effort: self.effort,
            full_access: self.full_access,
        }
    }
}

#[derive(Args)]
struct WaitOpts {
    /// Wait for the turn to end and print its status, reply and any failure message.
    /// With --json, see turn.status, turn.final_text and turn.error.
    #[arg(long)]
    wait: bool,
    /// Seconds to wait with --wait. On Grok outside a leader, Devin and Vibe, this
    /// timeout cancels the turn.
    #[arg(long, default_value_t = DEFAULT_TIMEOUT.as_secs())]
    timeout: u64,
}

impl WaitOpts {
    fn wait(&self) -> Wait {
        if self.wait {
            Wait::Turn(ops::deadline(Duration::from_secs(self.timeout)))
        } else {
            Wait::Accepted(None)
        }
    }
}

/// The turn a command names.
#[derive(Args)]
#[group(required = true, multiple = false)]
struct TurnOpts {
    /// Turn ID, from a command's output or read --json.
    #[arg(long)]
    turn: Option<String>,
    /// Receipt ID from new, fork or send.
    #[arg(long)]
    receipt: Option<String>,
}

impl TurnOpts {
    fn target(self) -> TurnRef {
        match (self.turn, self.receipt) {
            (Some(t), _) => TurnRef::Turn(t),
            (None, Some(r)) => TurnRef::Receipt(r),
            (None, None) => unreachable!("clap requires --turn or --receipt"),
        }
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Show each agent's installed version, shared service state, available operations and
    /// detected sender.
    Status,
    /// List an agent's model IDs and their effort values, sorted by ID.
    Models {
        /// codex, claude, opencode, grok, antigravity, pi, devin or vibe.
        agent: String,
        /// Case-insensitive substring filter on model ID.
        query: Option<String>,
        /// Models per page.
        #[arg(long, default_value_t = ops::MODELS_LIMIT)]
        limit: usize,
        /// Cursor printed by a previous page.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// List sessions, newest first per agent.
    Ls {
        /// Filter by agent: codex, claude, opencode, grok, antigravity, pi, devin or vibe.
        #[arg(long)]
        agent: Option<String>,
        /// Only sessions in this working directory.
        #[arg(long)]
        cwd: Option<PathBuf>,
        /// Include sub-agent sessions and sessions of unknown origin.
        #[arg(long)]
        all: bool,
        /// Sessions per agent per page.
        #[arg(long, default_value_t = ops::LS_LIMIT)]
        limit: u32,
        /// Cursor printed by a previous page (requires --agent).
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Start a session with a first message; prints its handle and a receipt.
    New {
        /// codex, claude, opencode, grok, antigravity, pi, devin or vibe.
        agent: String,
        /// The first message.
        prompt: String,
        /// Working directory of the session.
        #[arg(long, default_value = ".")]
        cwd: PathBuf,
        /// Title shown by ls (unsupported on antigravity).
        #[arg(long)]
        name: Option<String>,
        #[command(flatten)]
        settings: NewSettingsOpts,
        #[command(flatten)]
        wait: WaitOpts,
        #[command(flatten)]
        sender: SenderOpts,
    },
    /// Start a session from a copy of another session's history in the same directory and
    /// send a first message, leaving the source unchanged (codex, claude, opencode, grok, pi, vibe).
    Fork {
        /// Handle (agent:id) of the session to copy.
        handle: String,
        /// The first message of the new session.
        prompt: String,
        /// Title shown by ls; default: the agent's title for a fork.
        #[arg(long)]
        name: Option<String>,
        #[command(flatten)]
        settings: ForkSettingsOpts,
        #[command(flatten)]
        wait: WaitOpts,
        #[command(flatten)]
        sender: SenderOpts,
    },
    /// Send a message to a session; prints a receipt, or with --wait the finished turn.
    Send {
        /// Session handle (agent:id) from ls, new or fork.
        handle: String,
        /// The message.
        text: String,
        /// Deliver into the running turn at its next step instead of queuing after the
        /// current reply (codex, opencode, grok session in a live leader). Starts a new turn
        /// when idle, or on opencode when the current reply has already finished.
        #[arg(long)]
        steer: bool,
        #[command(flatten)]
        settings: SendSettingsOpts,
        #[command(flatten)]
        wait: WaitOpts,
        #[command(flatten)]
        sender: SenderOpts,
    },
    /// Read a session's newest messages, oldest first.
    Read {
        /// Session handle (agent:id).
        handle: String,
        /// Messages per page.
        #[arg(long, default_value_t = ops::READ_LIMIT)]
        limit: usize,
        /// Cursor printed by a previous page, for older messages.
        #[arg(long)]
        cursor: Option<String>,
        /// Include intermediate commentary, tool calls and runtime messages; default: prompts
        /// and final replies.
        #[arg(long)]
        all: bool,
        /// Print the agent's raw records of the span instead of normalized messages.
        #[arg(long)]
        raw: bool,
    },
    /// Wait for a turn to finish and print its status, reply and any failure message.
    /// With --json, see turn.status, turn.final_text and turn.error.
    Wait {
        /// Session handle (agent:id).
        handle: String,
        #[command(flatten)]
        turn: TurnOpts,
        /// Seconds to wait.
        #[arg(long, default_value_t = DEFAULT_TIMEOUT.as_secs())]
        timeout: u64,
    },
    /// Interrupt a running turn that an agent-talk message started, and print how it ended.
    Stop {
        /// Session handle (agent:id).
        handle: String,
        #[command(flatten)]
        turn: TurnOpts,
    },
    /// Serve models, ls, new, fork, send, read, wait and stop as MCP tools on stdio.
    Mcp {
        /// Attribute every new, fork and send to this handle; default: AGENT_TALK_CALLER or the
        /// calling session, if detected.
        #[arg(long)]
        caller: Option<String>,
    },
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("AGENT_TALK_LOG")
                .unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let cli = Cli::parse();
    let json = cli.json;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    if let Cmd::Mcp { caller } = cli.cmd {
        return match rt.block_on(mcp::serve(caller)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("error: {e}");
                ExitCode::from(e.code.exit_code())
            }
        };
    }
    agents::lifecycle::interrupt_on_signals();
    let res = rt.block_on(async {
        let store = Store::open()?;
        run(&store, cli.cmd, json).await
    });
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if json {
                // Nothing more can be reported when this write fails.
                let _ = emit(|out| writeln!(out, "{}", pretty(&json!({ "error": e }))));
            } else {
                eprintln!("error: {e}");
                if let Some(state) = e.state {
                    eprintln!("state: {state}");
                }
                if let Some(v) = &e.agent_error {
                    eprintln!("agent error: {} {}", v.code, v.message);
                }
                if let Some(r) = &e.receipt {
                    eprintln!("handle: {}", r.handle);
                    eprintln!("receipt: {}", receipt_line(r));
                }
                for a in &e.approvals {
                    eprintln!("{}", approval_line(a));
                }
            }
            ExitCode::from(e.code.exit_code())
        }
    }
}

/// Sender of a CLI mutation (docs/behaviour.md#provenance-and-hops).
fn cli_caller(explicit: Option<String>) -> model::Result<Caller> {
    if let Some(c) = pinned_caller(explicit)? {
        return Ok(c);
    }
    for (var, agent) in agents::child::SESSION_VARS {
        if let Some(id) = env_var(var) {
            return Ok(Caller::agent(&format!("{agent}:{id}")));
        }
    }
    Ok(Caller::UNKNOWN)
}

/// Run one command and print its result: `--json` as is, else the command's text.
async fn run(store: &Store, cmd: Cmd, json: bool) -> model::Result<()> {
    match cmd {
        Cmd::Status => {
            let out = ops::status(store, cli_caller(None)?).await;
            print(json, &out, print_status)
        }
        Cmd::Models {
            agent,
            query,
            limit,
            cursor,
        } => {
            let args = ModelsArgs {
                agent,
                query,
                limit,
                cursor,
            };
            print(json, &ops::models(store, args).await?, print_models)
        }
        Cmd::Ls {
            agent,
            cwd,
            all,
            limit,
            cursor,
        } => {
            let args = LsArgs {
                agent,
                cwd,
                all,
                limit,
                cursor,
            };
            print(json, &ops::ls(store, args).await?, print_sessions)
        }
        Cmd::New {
            agent,
            prompt,
            cwd,
            name,
            settings,
            wait,
            sender,
        } => {
            let first = FirstArgs {
                prompt,
                name,
                settings: settings.settings(),
                wait: wait.wait(),
                from: cli_caller(sender.from)?,
            };
            let args = NewArgs { agent, cwd, first };
            print(json, &ops::new(store, args).await?, print_outcome)
        }
        Cmd::Fork {
            handle,
            prompt,
            name,
            settings,
            wait,
            sender,
        } => {
            let first = FirstArgs {
                prompt,
                name,
                settings: settings.settings(),
                wait: wait.wait(),
                from: cli_caller(sender.from)?,
            };
            let args = ForkArgs { handle, first };
            print(json, &ops::fork(store, args).await?, print_outcome)
        }
        Cmd::Send {
            handle,
            text,
            steer,
            settings,
            wait,
            sender,
        } => {
            let args = SendArgs {
                handle,
                text,
                steer,
                settings: settings.settings(),
                wait: wait.wait(),
                from: cli_caller(sender.from)?,
            };
            print(json, &ops::send(store, args).await?, print_outcome)
        }
        Cmd::Read {
            handle,
            limit,
            cursor,
            all,
            raw,
        } => {
            let args = ReadArgs {
                handle,
                query: ReadQuery { limit, cursor, all },
                raw,
            };
            print(json, &ops::read(store, args).await?, print_read)
        }
        Cmd::Wait {
            handle,
            turn,
            timeout,
        } => {
            let args = WaitArgs {
                handle,
                target: turn.target(),
                timeout: Duration::from_secs(timeout),
            };
            print(json, &ops::wait(store, args).await?, print_outcome)
        }
        Cmd::Stop { handle, turn } => {
            let args = StopArgs {
                handle,
                target: turn.target(),
            };
            print(json, &ops::stop(store, args).await?, print_outcome)
        }
        Cmd::Mcp { .. } => unreachable!("handled in main"),
    }
}

fn print<T: Serialize>(
    json: bool,
    v: &T,
    human: fn(&mut dyn Write, &T) -> io::Result<()>,
) -> model::Result<()> {
    emit(|out| {
        if json {
            writeln!(out, "{}", pretty(v))
        } else {
            human(out, v)
        }
    })
}

/// Write to stdout. A reader that went away (`agent-talk ls | head`) ends the output
/// quietly, as with any Unix tool.
fn emit(write: impl FnOnce(&mut dyn Write) -> io::Result<()>) -> model::Result<()> {
    let mut out = io::stdout().lock();
    match write(&mut out).and_then(|()| out.flush()) {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        r => r.map_err(|e| model::Error::transport("stdout", e)),
    }
}

fn pretty(v: &impl Serialize) -> String {
    serde_json::to_string_pretty(v).expect("serializable")
}

fn or_dash(v: Option<&str>) -> &str {
    v.unwrap_or("-")
}

fn receipt_line(r: &Receipt) -> String {
    format!(
        "{} state={} queue={} turn={}",
        r.receipt_id,
        r.state,
        or_dash(r.queue_id.as_deref()),
        or_dash(r.turn_id.as_deref())
    )
}

fn approval_line(a: &Approval) -> String {
    format!("approval {}: {} ({})", a.outcome, a.summary, a.kind)
}

fn print_status(out: &mut dyn Write, Status { agents, sender }: &Status) -> io::Result<()> {
    for p in agents {
        let version = p.version.as_deref().unwrap_or("version unknown");
        writeln!(out, "{:<12} {version}", p.agent)?;
        if let Some(shared) = &p.shared {
            writeln!(out, "{:<12} {shared}", "")?;
        }
        let available: Vec<&str> = p
            .operations
            .iter()
            .filter(|o| o.available)
            .map(|o| o.name)
            .collect();
        if !available.is_empty() {
            writeln!(out, "{:<12} available: {}", "", available.join(" "))?;
        }
        // Operations blocked for the same reason share one line.
        let mut blocked: Vec<(&str, Vec<&str>)> = Vec::new();
        for o in p.operations.iter().filter(|o| !o.available) {
            let reason = o.reason.as_deref().unwrap_or("unavailable");
            match blocked.iter_mut().find(|(r, _)| *r == reason) {
                Some((_, names)) => names.push(o.name),
                None => blocked.push((reason, vec![o.name])),
            }
        }
        for (reason, names) in blocked {
            writeln!(out, "{:<12} {}: {reason}", "", names.join(", "))?;
        }
    }
    let sender = sender.session.as_deref().unwrap_or("unknown");
    writeln!(out, "{:<12} {sender}", "sender")
}

fn print_models(
    out: &mut dyn Write,
    Models {
        models,
        next_cursor,
    }: &Models,
) -> io::Result<()> {
    for m in models {
        writeln!(out, "{:<48} {}", m.id, m.efforts.join(" "))?;
    }
    if let Some(c) = next_cursor {
        writeln!(out, "next cursor: {c}")?;
    }
    Ok(())
}

fn print_sessions(
    out: &mut dyn Write,
    Sessions {
        sessions,
        next_cursors,
        errors,
    }: &Sessions,
) -> io::Result<()> {
    for x in sessions {
        let label = x
            .name
            .as_deref()
            .or(x.preview.as_deref())
            .unwrap_or("")
            .lines()
            .next()
            .unwrap_or("");
        writeln!(
            out,
            "{}  {:<7} loaded={:<3} origin={:<10} {}  {}",
            x.handle,
            x.state,
            x.observations.loaded,
            x.observations.origin,
            or_dash(x.cwd.as_deref()),
            label.chars().take(60).collect::<String>()
        )?;
    }
    for (p, c) in next_cursors {
        if let Some(c) = c {
            writeln!(out, "next cursor ({p}): {c}")?;
        }
    }
    for e in errors {
        writeln!(out, "{}: {}", e.agent, e.error.message)?;
    }
    Ok(())
}

fn print_read(
    out: &mut dyn Write,
    Read {
        messages,
        raw,
        next_cursor,
        ..
    }: &Read,
) -> io::Result<()> {
    for m in messages.iter().flatten() {
        let time = m
            .timestamp
            .as_deref()
            .and_then(|t| t.parse::<jiff::Timestamp>().ok())
            .map(|t| {
                t.to_zoned_datetime(jiff::tz::TimeZone::system())
                    .strftime("%H:%M:%S ")
                    .to_string()
            })
            .unwrap_or_default();
        let label = match (m.role, m.from.as_ref()) {
            (Role::User, Some(from)) => match (from.kind, &from.session) {
                (CallerKind::Runtime, _) => "user runtime".to_string(),
                (CallerKind::Agent, Some(h)) => format!("user from {h}"),
                _ => "user".to_string(),
            },
            (Role::User, None) => "user".to_string(),
            (role, _) => format!("{role} {}", m.phase),
        };
        writeln!(out, "{time}[{label}] {}", m.text)?;
    }
    if let Some(rows) = raw {
        writeln!(out, "{}", pretty(rows))?;
    }
    if let Some(c) = next_cursor {
        writeln!(out, "next cursor: {c}")?;
    }
    Ok(())
}

/// Some agents put the same message in both the error and the reply.
fn turn_error(turn: &Turn) -> Option<&str> {
    if !matches!(turn.status, TurnStatus::Failed | TurnStatus::Unknown) {
        return None;
    }
    let e = turn.error.as_ref()?;
    let reason = e["message"]
        .as_str()
        .or_else(|| e["error"].as_str())
        .or_else(|| e.as_str())?;
    (!reason.is_empty() && Some(reason) != turn.final_text.as_deref()).then_some(reason)
}

fn print_outcome(out: &mut dyn Write, o: &Outcome) -> io::Result<()> {
    writeln!(out, "handle   {}", o.handle)?;
    if let Some(from) = &o.from {
        let kind = match from.kind {
            CallerKind::Agent => "agent",
            CallerKind::Unknown => "unknown",
            CallerKind::Runtime => "runtime",
        };
        let session = from.session.as_deref().unwrap_or("");
        writeln!(out, "from     {kind} {session}")?;
    }
    if let Some(r) = &o.receipt {
        writeln!(out, "receipt  {}", receipt_line(r))?;
    }
    if let Some(turn) = &o.turn {
        writeln!(out, "turn     {} status={}", turn.turn_id, turn.status)?;
        if let Some(basis) = &turn.basis {
            writeln!(out, "basis    {basis}")?;
        }
        if let Some(reason) = turn_error(turn) {
            writeln!(out, "error    {reason}")?;
        }
        if let Some(text) = &turn.final_text {
            writeln!(out, "{text}")?;
        }
    }
    for a in &o.approvals {
        writeln!(out, "{}", approval_line(a))?;
    }
    Ok(())
}
