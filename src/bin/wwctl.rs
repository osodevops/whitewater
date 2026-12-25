use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read, Write},
};

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::Value;
use uuid::Uuid;
use whitewater::{
    admin::{AdminClient, CLIENT_API_KEY_ENV},
    api::TemporaryReaderFetchRequest,
    control::{parse_wcl, Command, ControlExecution},
};

struct CliOptions {
    endpoint: String,
    api_key: Option<String>,
    script: Option<String>,
    write: Option<WriteOptions>,
    read: Option<ReadOptions>,
    validate: bool,
    doctor: bool,
    cheat: Option<Option<String>>,
    recipe: Option<RecipeOptions>,
    json: bool,
    table: bool,
}

struct RecipeOptions {
    name: String,
    domain: String,
    target: Option<String>,
    expire: String,
    tier: Option<String>,
    max_bytes: Option<String>,
    role: String,
}

struct ReadOptions {
    feed: String,
    after: Option<String>,
    after_event_time_ns: Option<String>,
    limit: Option<usize>,
    wait_ms: Option<u64>,
    new_only: bool,
    tail: bool,
    payload_only: bool,
}

struct WriteOptions {
    writer: String,
    session_epoch: u64,
    request_id: Uuid,
    event_time_ns: Option<i64>,
    key: Vec<u8>,
    payload: Vec<u8>,
    metadata: BTreeMap<String, Vec<u8>>,
}

impl CliOptions {
    fn parse(arguments: impl IntoIterator<Item = String>) -> Result<Option<Self>> {
        let mut endpoint =
            env::var("WHITEWATER_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7071".to_owned());
        let mut api_key = env::var(CLIENT_API_KEY_ENV).ok();
        let mut script = None;
        let mut json = false;
        let mut table = true;
        let mut write_mode = false;
        let mut read_mode = false;
        let mut validate = false;
        let mut doctor = false;
        let mut cheat: Option<Option<String>> = None;
        let mut recipe_name: Option<String> = None;
        let mut recipe_domain = "orders".to_owned();
        let mut recipe_target = None;
        let mut recipe_expire = "1w".to_owned();
        let mut recipe_tier = None;
        let mut recipe_max_bytes = None;
        let mut recipe_role = "orders.app".to_owned();
        let mut feed = None;
        let mut after = None;
        let mut after_event_time_ns = None;
        let mut limit = None;
        let mut wait_ms = None;
        let mut new_only = false;
        let mut tail = false;
        let mut payload_only = false;
        let mut writer = None;
        let mut session_epoch = None;
        let mut request_id = None;
        let mut event_time_ns = None;
        let mut key = None;
        let mut payload = None;
        let mut metadata = BTreeMap::new();
        let mut arguments = arguments.into_iter().peekable();
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "write" => write_mode = true,
                "read" => read_mode = true,
                "validate" => validate = true,
                "doctor" | "status" => doctor = true,
                "cheat" => {
                    let topic = arguments
                        .peek()
                        .filter(|next| !next.starts_with('-'))
                        .cloned();
                    if topic.is_some() {
                        arguments.next();
                    }
                    cheat = Some(topic);
                }
                "recipe" => {
                    let name = arguments
                        .peek()
                        .filter(|next| !next.starts_with('-'))
                        .cloned()
                        .unwrap_or_else(|| "list".to_owned());
                    if arguments.peek().is_some_and(|next| !next.starts_with('-')) {
                        arguments.next();
                    }
                    recipe_name = Some(name);
                }
                "--domain" => {
                    recipe_domain = arguments.next().context("--domain requires a name")?;
                }
                "--target" => {
                    recipe_target = Some(arguments.next().context("--target requires a name")?);
                }
                "--expire" => {
                    recipe_expire = arguments.next().context("--expire requires a duration")?;
                }
                "--tier" => {
                    recipe_tier = Some(arguments.next().context("--tier requires a duration")?);
                }
                "--max-bytes" => {
                    recipe_max_bytes =
                        Some(arguments.next().context("--max-bytes requires a size")?);
                }
                "--role" => {
                    recipe_role = arguments.next().context("--role requires a name")?;
                }
                "--feed" => feed = Some(arguments.next().context("--feed requires a name")?),
                "--after" => after = Some(arguments.next().context("--after requires a Cursor")?),
                "--after-event-time-ns" => {
                    let value = arguments
                        .next()
                        .context("--after-event-time-ns requires a value")?;
                    value
                        .parse::<i64>()
                        .context("--after-event-time-ns must be signed epoch nanoseconds")?;
                    after_event_time_ns = Some(value);
                }
                "--limit" => {
                    limit = Some(
                        arguments
                            .next()
                            .context("--limit requires a value")?
                            .parse()
                            .context("--limit must be an unsigned integer")?,
                    )
                }
                "--wait" => {
                    wait_ms = Some(
                        arguments
                            .next()
                            .context("--wait requires milliseconds")?
                            .parse()
                            .context("--wait must be an unsigned integer")?,
                    )
                }
                "--new-only" => new_only = true,
                "--tail" => tail = true,
                "--payload-only" => payload_only = true,
                "--writer" => writer = Some(arguments.next().context("--writer requires a name")?),
                "--session-epoch" => {
                    session_epoch = Some(
                        arguments
                            .next()
                            .context("--session-epoch requires a value")?
                            .parse()
                            .context("--session-epoch must be an unsigned integer")?,
                    )
                }
                "--request-id" => {
                    request_id = Some(
                        arguments
                            .next()
                            .context("--request-id requires a UUID")?
                            .parse()
                            .context("--request-id must be a UUID")?,
                    )
                }
                "--event-time-ns" => {
                    event_time_ns = Some(
                        arguments
                            .next()
                            .context("--event-time-ns requires a value")?
                            .parse()
                            .context("--event-time-ns must be a signed integer")?,
                    )
                }
                "--key" => {
                    key = Some(
                        arguments
                            .next()
                            .context("--key requires text")?
                            .into_bytes(),
                    )
                }
                "--key-base64" => {
                    key = Some(
                        STANDARD
                            .decode(arguments.next().context("--key-base64 requires a value")?)
                            .context("invalid --key-base64")?,
                    )
                }
                "--payload" => {
                    payload = Some(
                        arguments
                            .next()
                            .context("--payload requires text")?
                            .into_bytes(),
                    )
                }
                "--payload-base64" => {
                    payload = Some(
                        STANDARD
                            .decode(
                                arguments
                                    .next()
                                    .context("--payload-base64 requires a value")?,
                            )
                            .context("invalid --payload-base64")?,
                    )
                }
                "--payload-file" => {
                    let path = arguments.next().context("--payload-file requires a path")?;
                    payload =
                        Some(fs::read(&path).with_context(|| format!("failed to read {path}"))?);
                }
                "--payload-stdin" => {
                    let mut bytes = Vec::new();
                    io::stdin().read_to_end(&mut bytes)?;
                    payload = Some(bytes);
                }
                "--metadata" => {
                    let value = arguments
                        .next()
                        .context("--metadata requires name=base64")?;
                    let (name, encoded) = value
                        .split_once('=')
                        .context("--metadata requires name=base64")?;
                    metadata.insert(
                        name.to_owned(),
                        STANDARD
                            .decode(encoded)
                            .context("invalid Metadata base64")?,
                    );
                }
                "--endpoint" => {
                    endpoint = arguments.next().context("--endpoint requires a URL")?;
                }
                "--api-key" => {
                    api_key = Some(arguments.next().context("--api-key requires a value")?);
                }
                "-e" | "--execute" => {
                    script = Some(
                        arguments
                            .next()
                            .context("--execute requires a WCL statement")?,
                    );
                }
                "-f" | "--file" => {
                    let path = arguments.next().context("--file requires a path")?;
                    script = Some(
                        fs::read_to_string(&path)
                            .with_context(|| format!("failed to read {path}"))?,
                    );
                }
                "--json" => {
                    json = true;
                    table = false;
                }
                "--table" => table = true,
                "--no-table" => table = false,
                "-h" | "--help" => return Ok(None),
                value => bail!("unknown argument {value}; use --help"),
            }
        }
        let write = if write_mode {
            Some(WriteOptions {
                writer: writer.context("write requires --writer")?,
                session_epoch: session_epoch.context("write requires --session-epoch")?,
                request_id: request_id.unwrap_or_else(Uuid::new_v4),
                event_time_ns,
                key: key.context("write requires --key or --key-base64")?,
                payload: payload.context("write requires a payload source")?,
                metadata,
            })
        } else {
            None
        };
        if write_mode && read_mode {
            bail!("write and read modes are mutually exclusive");
        }
        if new_only && after.is_some() {
            bail!("--new-only cannot be combined with --after");
        }
        if after_event_time_ns.is_some() && (after.is_some() || new_only) {
            bail!("--after-event-time-ns cannot be combined with --after or --new-only");
        }
        let read = if read_mode {
            Some(ReadOptions {
                feed: feed.context("read requires --feed")?,
                after,
                after_event_time_ns,
                limit,
                wait_ms,
                new_only,
                tail,
                payload_only,
            })
        } else {
            None
        };
        let recipe = recipe_name.map(|name| RecipeOptions {
            name,
            domain: recipe_domain,
            target: recipe_target,
            expire: recipe_expire,
            tier: recipe_tier,
            max_bytes: recipe_max_bytes,
            role: recipe_role,
        });
        Ok(Some(Self {
            endpoint,
            api_key,
            script,
            write,
            read,
            validate,
            doctor,
            cheat,
            recipe,
            json,
            table,
        }))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let Some(options) = CliOptions::parse(env::args().skip(1))? else {
        print_help();
        return Ok(());
    };
    if let Some(topic) = options.cheat {
        println!("{}", cheat_sheet(topic.as_deref()));
        return Ok(());
    }
    if let Some(recipe) = options.recipe {
        println!("{}", render_recipe(&recipe)?);
        return Ok(());
    }
    if options.validate {
        let script = match options.script {
            Some(script) => script,
            None => {
                let mut stdin = String::new();
                io::stdin().read_to_string(&mut stdin)?;
                stdin
            }
        };
        return run_validate(&script);
    }
    let api_key = options.api_key.with_context(|| {
        format!("provide --api-key or set the {CLIENT_API_KEY_ENV} environment variable")
    })?;
    let client = AdminClient::new(options.endpoint, api_key);
    if options.doctor {
        return run_doctor(&client, options.json).await;
    }
    if let Some(write) = options.write {
        let writer = client.writer_session(write.writer, write.session_epoch);
        let result = writer
            .append(
                write.request_id,
                write.event_time_ns,
                &write.key,
                &write.payload,
                &write.metadata,
            )
            .await?;
        println!("{}", serde_json::to_string_pretty(&result)?);
    } else if let Some(read) = options.read {
        let result = client
            .fetch_temporary_reader(&TemporaryReaderFetchRequest {
                feed: read.feed,
                after: read.after,
                limit: read.limit,
                new_only: read.new_only,
                tail: read.tail,
                wait_ms: read.wait_ms,
                after_event_time_ns: read.after_event_time_ns,
            })
            .await?;
        if read.payload_only {
            let mut stdout = io::stdout().lock();
            for record in result.records {
                stdout.write_all(&STANDARD.decode(record.payload_base64)?)?;
                stdout.write_all(b"\n")?;
            }
        } else {
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
    } else if let Some(script) = options.script {
        match client.execute_wcl(&script).await {
            Ok(result) => print_execution(&result, options.json, options.table)?,
            Err(error) => {
                eprintln!("Error: {error}");
                if let Some(hint) = suggest_wcl_fix(&script, &error.to_string()) {
                    eprintln!("Hint: {hint}");
                }
                bail!("{error}");
            }
        }
    } else {
        run_shell(&client, options.json, options.table).await?;
    }
    Ok(())
}

fn run_validate(script: &str) -> Result<()> {
    match parse_wcl(script) {
        Ok(commands) => {
            println!("Valid WCL: {} statement(s)", commands.len());
            for (index, command) in commands.iter().enumerate() {
                println!("  {}. {}", index + 1, summarize_command(command));
            }
            Ok(())
        }
        Err(error) => {
            eprintln!("Syntax error: {error}");
            if let Some(hint) = suggest_wcl_fix(script, &error.to_string()) {
                eprintln!("Hint: {hint}");
            }
            bail!("{error}");
        }
    }
}

async fn run_doctor(client: &AdminClient, json: bool) -> Result<()> {
    let cp = client.control_plane_status().await.ok();
    let diag = client.diagnostics_explain().await.ok();
    let wcl = client
        .execute_wcl("SHOW STORAGE NODES; SHOW COMPATIBILITY;")
        .await
        .ok();
    if json {
        let report = serde_json::json!({
            "control_plane": cp,
            "diagnostics": diag,
            "catalog": wcl.as_ref().map(|e| &e.results),
        });
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    println!("=== Whitewater Riverbed Doctor ===");
    if let Some(cp) = &cp {
        println!(
            "Control Plane: role={} leader={} term={} revision={}",
            cp.get("role").and_then(Value::as_str).unwrap_or("-"),
            cp.get("leader").and_then(Value::as_str).unwrap_or("-"),
            cp.get("term")
                .map(ToString::to_string)
                .unwrap_or_else(|| "-".to_owned()),
            cp.get("applied_revision")
                .or_else(|| cp.get("revision"))
                .map(ToString::to_string)
                .unwrap_or_else(|| "-".to_owned()),
        );
    } else {
        println!("Control Plane: unavailable");
    }
    if let Some(diag) = &diag {
        let health = diag
            .get("status")
            .or_else(|| diag.get("health"))
            .and_then(Value::as_str)
            .unwrap_or("ok");
        println!("Operations Advisor: status={health}");
        if let Some(summary) = diag.get("summary").and_then(Value::as_str) {
            println!("  {summary}");
        }
        if let Some(findings) = diag.get("findings").and_then(Value::as_array) {
            if findings.is_empty() {
                println!("  Findings: none");
            } else {
                for finding in findings {
                    let sev = finding
                        .get("severity")
                        .and_then(Value::as_str)
                        .unwrap_or("info");
                    let msg = finding
                        .get("summary")
                        .or_else(|| finding.get("message"))
                        .and_then(Value::as_str)
                        .unwrap_or("-");
                    println!("  [{sev}] {msg}");
                }
            }
        }
    }
    if let Some(exec) = &wcl {
        for result in &exec.results {
            println!("\n{}:", result.statement);
            if let Some(rendered) = format_value_as_table(&result.data) {
                println!("{rendered}");
            } else {
                println!("{}", serde_json::to_string_pretty(&result.data)?);
            }
        }
    }
    Ok(())
}

async fn run_shell(client: &AdminClient, mut json: bool, mut table: bool) -> Result<()> {
    println!("Whitewater Control Language shell");
    println!("All commands use the authenticated Admin API. Type \\help or \\cheat for help.");
    let mut statement = String::new();
    loop {
        print!(
            "{}",
            if statement.is_empty() {
                "whitewater> "
            } else {
                "       ...> "
            }
        );
        io::stdout().flush()?;
        let mut line = String::new();
        if io::stdin().read_line(&mut line)? == 0 {
            println!();
            return Ok(());
        }
        let trimmed = line.trim();
        if statement.is_empty() && trimmed.starts_with('\\') {
            match handle_shell_meta(trimmed, client, &mut json, &mut table).await? {
                ShellAction::Quit => return Ok(()),
                ShellAction::Continue => continue,
                ShellAction::Execute(wcl) => {
                    execute_and_print(client, &wcl, json, table).await?;
                    continue;
                }
            }
        }
        if trimmed == "\\g" {
            if statement.trim().is_empty() {
                println!("No buffered statement.");
                continue;
            }
        } else {
            statement.push_str(&line);
        }
        if trimmed != "\\g" && !statement_complete(&statement) {
            continue;
        }
        execute_and_print(client, statement.trim(), json, table).await?;
        statement.clear();
    }
}

enum ShellAction {
    Quit,
    Continue,
    Execute(String),
}

async fn handle_shell_meta(
    trimmed: &str,
    client: &AdminClient,
    json: &mut bool,
    table: &mut bool,
) -> Result<ShellAction> {
    let mut parts = trimmed.split_whitespace();
    let command = parts.next().unwrap_or("");
    let rest: Vec<&str> = parts.collect();
    match command {
        "\\q" | "\\quit" | "\\exit" => Ok(ShellAction::Quit),
        "\\help" | "\\h" => {
            print_shell_help();
            Ok(ShellAction::Continue)
        }
        "\\json" => {
            *json = !*json;
            println!("JSON output {}", if *json { "enabled" } else { "disabled" });
            Ok(ShellAction::Continue)
        }
        "\\table" => {
            *table = !*table;
            println!(
                "Table output {}",
                if *table { "enabled" } else { "disabled" }
            );
            Ok(ShellAction::Continue)
        }
        "\\clear" => Ok(ShellAction::Continue),
        "\\g" => {
            println!("No buffered statement.");
            Ok(ShellAction::Continue)
        }
        "\\cheat" => {
            println!("{}", cheat_sheet(rest.first().copied()));
            Ok(ShellAction::Continue)
        }
        "\\doctor" | "\\status" => {
            if let Err(error) = run_doctor(client, *json).await {
                eprintln!("Doctor error: {error}");
            }
            Ok(ShellAction::Continue)
        }
        "\\check" => {
            let script = trimmed.strip_prefix("\\check").unwrap_or("").trim();
            if script.is_empty() {
                println!("Usage: \\check <WCL statement>");
            } else if let Err(error) = run_validate(script) {
                eprintln!("{error}");
            }
            Ok(ShellAction::Continue)
        }
        "\\d" => match resolve_d_shortcut(rest.first().copied()) {
            Ok(wcl) => Ok(ShellAction::Execute(wcl)),
            Err(message) => {
                println!("{message}");
                Ok(ShellAction::Continue)
            }
        },
        "\\desc" => {
            if rest.len() == 2 {
                Ok(ShellAction::Execute(format!(
                    "DESCRIBE {} {};",
                    rest[0].to_ascii_uppercase(),
                    rest[1]
                )))
            } else {
                println!("Usage: \\desc <DOMAIN|FEED|STATESTORE|PIPE|SUBSCRIPTION|READER|WRITER|INDEX|ROLE> <name>");
                Ok(ShellAction::Continue)
            }
        }
        "\\retention" => match resolve_retention_shortcut(&rest) {
            Ok(wcl) => Ok(ShellAction::Execute(wcl)),
            Err(message) => {
                println!("{message}");
                Ok(ShellAction::Continue)
            }
        },
        other => {
            println!("Unknown shell command: {other} (type \\help)");
            Ok(ShellAction::Continue)
        }
    }
}

fn resolve_d_shortcut(target: Option<&str>) -> std::result::Result<String, String> {
    let sql = match target.unwrap_or("domains").to_ascii_lowercase().as_str() {
        "domains" | "d" => "SHOW DOMAINS;",
        "feeds" | "f" => "SHOW FEEDS;",
        "stores" | "statestores" | "s" => "SHOW STATESTORES;",
        "pipes" | "p" => "SHOW PIPES;",
        "subs" | "subscriptions" => "SHOW SUBSCRIPTIONS;",
        "readers" | "r" => "SHOW READERS;",
        "writers" | "w" => "SHOW WRITERS;",
        "indexes" | "i" => "SHOW INDEXES;",
        "policies" | "retention" => "SHOW HISTORY POLICIES;",
        "holds" => "SHOW LEGAL HOLDS;",
        "schemas" => "SHOW SCHEMAS;",
        "nodes" | "n" => "SHOW STORAGE NODES;",
        "roles" => "SHOW ROLES;",
        "grants" => "SHOW GRANTS;",
        "keys" => "SHOW API KEYS;",
        "links" => "SHOW LINKS;",
        "distributaries" => "SHOW DISTRIBUTARIES;",
        "audit" => "SHOW AUDIT EVENTS LIMIT 25;",
        "compat" | "compatibility" => "SHOW COMPATIBILITY;",
        other => {
            return Err(format!(
                "Unknown \\d target '{other}'. Try: domains, feeds, stores, pipes, subs, readers, writers, indexes, policies, holds, schemas, nodes, roles, grants, keys, audit, compat"
            ));
        }
    };
    Ok(sql.to_owned())
}

fn resolve_retention_shortcut(args: &[&str]) -> std::result::Result<String, String> {
    if args.is_empty() {
        return Ok("SHOW HISTORY POLICIES;".to_owned());
    }
    let target = args[0];
    let scope = if target.contains('.') {
        "FEED"
    } else {
        "DOMAIN"
    };
    if args.len() == 1 {
        return Ok(format!("DESCRIBE {scope} {target};"));
    }
    let mut clauses = Vec::new();
    for arg in &args[1..] {
        if let Some(val) = arg.strip_prefix("tier=") {
            clauses.push(format!("TIER AFTER {val}"));
        } else if let Some(val) = arg.strip_prefix("expire=") {
            clauses.push(format!("EXPIRE AFTER {val}"));
        } else if let Some(val) = arg.strip_prefix("max=") {
            clauses.push(format!("MAX RETAINED BYTES {val}"));
        } else if arg.eq_ignore_ascii_case("drop") {
            return Ok(format!("DROP HISTORY POLICY ON {scope} {target};"));
        } else if arg.chars().last().is_some_and(|c| matches!(c, 'b' | 'B')) {
            clauses.push(format!("MAX RETAINED BYTES {arg}"));
        } else {
            clauses.push(format!("EXPIRE AFTER {arg}"));
        }
    }
    if clauses.is_empty() {
        return Err(
            "Usage: \\retention [<domain-or-feed> [1w] [50GiB] [tier=30m] | drop]".to_owned(),
        );
    }
    Ok(format!(
        "SET HISTORY POLICY ON {scope} {target} {};",
        clauses.join(" ")
    ))
}

async fn execute_and_print(
    client: &AdminClient,
    script: &str,
    json: bool,
    table: bool,
) -> Result<()> {
    match client.execute_wcl(script).await {
        Ok(result) => print_execution(&result, json, table)?,
        Err(error) => {
            eprintln!("Error: {error}");
            if let Some(hint) = suggest_wcl_fix(script, &error.to_string()) {
                eprintln!("Hint: {hint}");
            }
        }
    }
    Ok(())
}

fn summarize_command(command: &Command) -> String {
    match command {
        Command::CreateDomain { name } => format!("CREATE DOMAIN {name}"),
        Command::CreateFeed { name, encrypted } => {
            if *encrypted {
                format!("CREATE FEED {name} ENCRYPTED")
            } else {
                format!("CREATE FEED {name}")
            }
        }
        Command::DefineStateStore {
            name, named_keys, ..
        } => format!(
            "DEFINE STATESTORE {name} ({} named key(s))",
            named_keys.len()
        ),
        Command::SetHistoryPolicy { scope, policy } => format!(
            "SET HISTORY POLICY ON {} (tier={:?}, expire={:?}, max_bytes={:?})",
            scope.target_name(),
            policy.tier_after_ns,
            policy.expire_after_ns,
            policy.max_retained_bytes
        ),
        Command::SetLegalHold { feed, reason } => {
            format!("SET LEGAL HOLD ON FEED {feed} (reason={reason:?})")
        }
        Command::EraseFeed { feed } => format!("ERASE FEED {feed}"),
        Command::RotateFeedKeyEnvelopes => "ROTATE ENCRYPTION KEYS".to_owned(),
        Command::CreateSubscription { name, .. } => format!("CREATE SUBSCRIPTION {name}"),
        Command::DefinePipe { name, .. } => format!("CREATE PIPE {name}"),
        Command::DefineIndex { name, feed, .. } => format!("CREATE INDEX {name} ON {feed}"),
        Command::Show { kind, limit } => format!("SHOW {kind:?} (limit={limit:?})"),
        Command::Describe { kind, name } => format!("DESCRIBE {kind:?} {name}"),
        other => format!("{other:?}")
            .split('{')
            .next()
            .unwrap_or("Command")
            .trim()
            .to_owned(),
    }
}

fn suggest_wcl_fix(script: &str, error: &str) -> Option<String> {
    let upper = script.trim().to_ascii_uppercase();
    let first = upper.split_whitespace().next().unwrap_or("");
    let err_lower = error.to_ascii_lowercase();
    if first == "DELETE" || first == "REMOVE" || first == "RM" {
        return Some(
            "WCL uses `DROP <KIND> <name>;` to remove resources (or `ERASE FEED <name>;` for cryptographic erasure).".to_owned(),
        );
    }
    if first == "LIST" || first == "LS" {
        return Some(
            "WCL uses `SHOW <PLURAL>;` (e.g., `SHOW FEEDS;`, `SHOW STATESTORES;`, `SHOW HISTORY POLICIES;`).".to_owned(),
        );
    }
    if first == "SELECT" || first == "QUERY" {
        return Some(
            "WCL queries indexes with `GET INDEX <name> EQ|PREFIX|RANGE ...;`. Use `wwctl read --feed <name>` to read Feed records.".to_owned(),
        );
    }
    if first == "ALTER" || first == "UPDATE" {
        return Some(
            "WCL uses `SET HISTORY POLICY ON ...`, `SET SCHEMA ON ...`, `SET LEGAL HOLD ON FEED ...`, or `RENAME <KIND> <old> TO <new>;`.".to_owned(),
        );
    }
    if upper.contains("RETENTION") && !upper.contains("HISTORY POLICY") {
        return Some(
            "Feed retention is configured via `SET HISTORY POLICY ON DOMAIN|FEED <name> EXPIRE AFTER 1w MAX RETAINED BYTES 50GiB;`.".to_owned(),
        );
    }
    if err_lower.contains("duration") {
        return Some(
            "Durations must be positive integers ending in `ms`, `s`, `m`, `h`, `d`, or `w` (e.g., `30m`, `7d`, `1w`).".to_owned(),
        );
    }
    if err_lower.contains("byte size") || err_lower.contains("max retained bytes") {
        return Some(
            "Byte sizes accept integers or suffixes `B`, `KB`, `KiB`, `MB`, `MiB`, `GB`, `GiB`, `TB`, `TiB` (e.g., `50GiB`).".to_owned(),
        );
    }
    if err_lower.contains("unterminated quoted string") {
        return Some(
            "Close single-quoted strings with `'`; escape a literal single quote by doubling it (`''`).".to_owned(),
        );
    }
    None
}

fn cheat_sheet(topic: Option<&str>) -> String {
    match topic.unwrap_or("overview").to_ascii_lowercase().as_str() {
        "retention" | "history" | "policies" => "\
History Policy, Retention, Legal Holds & Erasure:
  SET HISTORY POLICY ON DOMAIN orders TIER AFTER 30m EXPIRE AFTER 1w;
  SET HISTORY POLICY ON FEED orders.events EXPIRE AFTER 14d MAX RETAINED BYTES 50GiB;
  DROP HISTORY POLICY ON FEED orders.events;
  SHOW HISTORY POLICIES;
  SET LEGAL HOLD ON FEED orders.events REASON 'litigation-2026';
  DROP LEGAL HOLD ON FEED orders.events;
  SHOW LEGAL HOLDS;
  CREATE FEED orders.pii ENCRYPTED;
  ERASE FEED orders.pii;
Durations: <n><ms|s|m|h|d|w>   Byte sizes: <n>[B|KB|KiB|MB|MiB|GB|GiB|TB|TiB]"
            .to_owned(),
        "stores" | "statestore" | "statestores" => "\
StateStores (Manual & Feed-Sourced):
  CREATE STATESTORE crm.customers KEYS email UNIQUE, region;
  DEFINE STATESTORE orders.latest FROM FEED orders.events
    KEYS customer_id = JSON 'customer.id', status = METADATA 'status';
  SHOW STATESTORES;
  DESCRIBE STATESTORE crm.customers;
  DROP STATESTORE crm.customers;"
            .to_owned(),
        "pipes" | "windows" | "window" => "\
Managed Pipes (Forward, Enrich, Rolling Window):
  CREATE PIPE orders.relay FROM SUBSCRIPTION orders.sub TO FEED orders.out;
  CREATE PIPE orders.enrich FROM SUBSCRIPTION orders.sub TO FEED orders.enriched
    ENRICH STATESTORE crm.customers STRICT BY KEY MISS QUARANTINE orders.dlq;
  CREATE PIPE orders.hourly FROM SUBSCRIPTION orders.sub TO STATESTORE orders.panes
    WINDOW 1h EVENT WATERMARK 5m GRACE 30s EXPIRE 2h LIMIT KEYS 256 LIMIT BYTES 128KiB
    BY JSON 'customer_id' SUM JSON 'amount' EMIT TO FEED orders.totals;
  PAUSE PIPE orders.hourly;  RESUME PIPE orders.hourly;
  MOVE PIPE COMPUTE LEASE orders.hourly TO NODE node-2;"
            .to_owned(),
        "subscriptions" | "readers" | "writers" | "sessions" => "\
Writers, Readers & Subscriptions:
  CREATE WRITER orders.checkout TO orders.events;
  OPEN WRITER SESSION orders.checkout;
  REVOKE WRITER SESSION orders.checkout EPOCH 1;
  CREATE READER orders.audit FROM orders.events START AT BEGINNING;
  OPEN READER SESSION orders.audit CAPACITY 64;
  CLOSE READER SESSION orders.audit EPOCH 1;
  SEEK READER orders.audit TO NOW;
  CREATE SUBSCRIPTION orders.workers FROM orders.events
    START AT BEGINNING DELIVERY DELAY 30s MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;
  CREATE SUBSCRIPTION orders.all FROM DOMAIN orders START AT BEGINNING;
  SEEK SUBSCRIPTION orders.workers TO BEGINNING;"
            .to_owned(),
        "indexes" | "index" => "\
Secondary Indexes:
  CREATE INDEX orders.bycustomer ON orders.events FIELDS JSON 'customer_id', METADATA 'region';
  CREATE UNIQUE INDEX orders.bykey ON orders.events FIELDS KEY;
  GET INDEX orders.bycustomer EQ 'cust-42' LIMIT 20 STRICT WAIT 1000;
  GET INDEX orders.bycustomer PREFIX 'cust-' MATCH '42';
  GET INDEX orders.bycustomer RANGE 100 TO 200 LIMIT 50;
  REBUILD INDEX orders.bycustomer;
  REBUILD INDEXES IN DOMAIN orders;"
            .to_owned(),
        "schemas" | "schema" => "\
Record Schemas (JSON, JSONSCHEMA, AVRO, PROTOBUF, TEXT, BYTES, CUSTOM <name>):
  SET SCHEMA ON DOMAIN orders VALUE JSON SUBJECT 'orders-v1';
  SET SCHEMA ON FEED orders.events KEY TEXT VALUE PROTOBUF SUBJECT 'com.acme.Order' DEFINITION '...';
  DROP SCHEMA ON FEED orders.events;
  SHOW SCHEMAS;"
            .to_owned(),
        "security" | "rbac" | "roles" | "keys" | "audit" => "\
RBAC, API Keys & Audit:
  CREATE ROLE orders.app;
  GRANT READ, WRITE ON NAMESPACE orders.* TO ROLE orders.app;
  DENY WRITE ON NAMESPACE orders.audit TO ROLE orders.app;
  REVOKE WRITE ON NAMESPACE orders.* FROM ROLE orders.app;
  EXPLAIN ACCESS FOR ROLE orders.app ACTION WRITE ON FEED orders.events;
  ISSUE API KEY orders.svc ROLE orders.app DIGEST <64-hex-blake3> EXPIRES AT <unix-ns>;
  REVOKE API KEY orders.svc;
  SHOW API KEYS;  SHOW GRANTS;  SHOW AUDIT EVENTS LIMIT 50;"
            .to_owned(),
        "nodes" | "cluster" | "drain" | "distributaries" => "\
Cluster, Nodes & Cross-Riverbed Distributaries:
  SHOW STORAGE NODES;  SHOW COMPATIBILITY;
  REGISTER STORAGE NODE store-4 AT http://store-4:7071 WITH CAPABILITIES storage,compute;
  DRAIN STORAGE NODE store-4;  INSPECT DRAIN FOR STORAGE NODE store-4;
  UNDRAIN STORAGE NODE store-4;  RETIRE STORAGE NODE store-4;
  INSPECT PLACEMENT FOR FEED orders.events;
  CREATE RIVERBED LINK dr AT 'https://dr-1:7071,https://dr-2:7071' WITH KEY ENV WW_DR_KEY;
  CREATE DISTRIBUTARY orders.dr FROM LINK dr FEED orders.events INTO orders.events;
  MOVE DISTRIBUTARY LEASE orders.dr TO NODE node-2;"
            .to_owned(),
        _ => "\
WCL Quick Reference — run `wwctl cheat <topic>` for full syntax:
  Topics: retention | stores | pipes | subscriptions | indexes | schemas | security | nodes
Core resources:
  CREATE DOMAIN <d>;                       CREATE FEED <d>.<f> [ENCRYPTED];
  CREATE STATESTORE <d>.<s> [KEYS ...];    CREATE INDEX <d>.<i> ON <d>.<f> FIELDS ...;
  CREATE WRITER <d>.<w> TO <d>.<f>;        CREATE READER <d>.<r> FROM <d>.<f>;
  CREATE SUBSCRIPTION <d>.<s> FROM <d>.<f>;CREATE PIPE <d>.<p> FROM SUBSCRIPTION ...;
  SET HISTORY POLICY ON DOMAIN|FEED <t> EXPIRE AFTER 1w MAX RETAINED BYTES 50GiB;
  SHOW <DOMAINS|FEEDS|STATESTORES|PIPES|SUBSCRIPTIONS|HISTORY POLICIES|LEGAL HOLDS|STORAGE NODES>;
  DESCRIBE <KIND> <name>;  RENAME <KIND> <old> TO <new>;  DROP <KIND> <name>;
Tip: run `wwctl recipe list` for ready-to-run templates or `wwctl validate -f file.wcl`."
            .to_owned(),
    }
}

fn render_recipe(opts: &RecipeOptions) -> Result<String> {
    let d = &opts.domain;
    match opts.name.to_ascii_lowercase().as_str() {
        "list" => Ok("\
Available WCL recipes (`wwctl recipe <name> [options]`):
  retention   Configure Feed/Domain retention (--target, --expire, --tier, --max-bytes)
  pipeline    Domain + Feed + Retention + Writer + Subscription (--domain, --expire)
  store       Manual + Feed-sourced StateStores with named keys (--domain)
  enrich      Enrichment Pipe joining a Feed against a StateStore (--domain)
  window      Rolling event-time Window Pipe with watermark, grace & emit (--domain)
  rbac        Role + least-privilege namespace grants + access check (--domain, --role)
  legal-hold  Encrypted Feed + Legal Hold + inspection commands (--target)"
            .to_owned()),
        "retention" => {
            let target = opts.target.clone().unwrap_or_else(|| format!("{d}.events"));
            let scope = if target.contains('.') {
                "FEED"
            } else {
                "DOMAIN"
            };
            let mut clauses = Vec::new();
            if let Some(tier) = &opts.tier {
                clauses.push(format!("TIER AFTER {tier}"));
            }
            clauses.push(format!("EXPIRE AFTER {}", opts.expire));
            if let Some(max_bytes) = &opts.max_bytes {
                clauses.push(format!("MAX RETAINED BYTES {max_bytes}"));
            }
            Ok(format!(
                "-- Configure automatic retention on {scope} {target}\n\
                 SET HISTORY POLICY ON {scope} {target}\n  {};\n\
                 SHOW HISTORY POLICIES;\n\
                 DESCRIBE {scope} {target};",
                clauses.join("\n  ")
            ))
        }
        "pipeline" => Ok(format!(
            "-- Core event pipeline for Domain '{d}'\n\
             CREATE DOMAIN {d};\n\
             CREATE FEED {d}.events;\n\
             SET HISTORY POLICY ON DOMAIN {d} EXPIRE AFTER {};\n\
             CREATE WRITER {d}.producer TO {d}.events;\n\
             CREATE SUBSCRIPTION {d}.workers FROM {d}.events\n\
               START AT BEGINNING\n\
               MAX DELIVERY ATTEMPTS 5 THEN QUARANTINE;\n\
             SHOW FEEDS;",
            opts.expire
        )),
        "store" => Ok(format!(
            "-- Manual and Feed-sourced StateStores in Domain '{d}'\n\
             CREATE DOMAIN {d};\n\
             CREATE FEED {d}.events;\n\
             CREATE STATESTORE {d}.customers KEYS email UNIQUE, region;\n\
             CREATE STATESTORE {d}.latest FROM FEED {d}.events\n\
               KEYS customer_id = JSON 'customer_id', status = METADATA 'status';\n\
             SHOW STATESTORES;"
        )),
        "enrich" => Ok(format!(
            "-- Enrichment Pipe joining '{d}.events' against '{d}.customers'\n\
             CREATE DOMAIN {d};\n\
             CREATE FEED {d}.events;\n\
             CREATE FEED {d}.enriched;\n\
             CREATE FEED {d}.dlq;\n\
             CREATE STATESTORE {d}.customers KEYS email UNIQUE;\n\
             CREATE SUBSCRIPTION {d}.enrichsub FROM {d}.events START AT BEGINNING;\n\
             CREATE PIPE {d}.enricher FROM SUBSCRIPTION {d}.enrichsub\n\
               TO FEED {d}.enriched\n\
               ENRICH STATESTORE {d}.customers BY KEY\n\
               MISS QUARANTINE {d}.dlq;"
        )),
        "window" => Ok(format!(
            "-- Rolling 1h event-time Window Pipe in Domain '{d}'\n\
             CREATE DOMAIN {d};\n\
             CREATE FEED {d}.events;\n\
             CREATE FEED {d}.hourlytotals;\n\
             CREATE STATESTORE {d}.hourlypanes KEYS key, pane;\n\
             CREATE SUBSCRIPTION {d}.windowsub FROM {d}.events START AT BEGINNING;\n\
             CREATE PIPE {d}.hourly FROM SUBSCRIPTION {d}.windowsub\n\
               TO STATESTORE {d}.hourlypanes\n\
               WINDOW 1h EVENT WATERMARK 5m GRACE 30s EXPIRE 2h\n\
               LIMIT KEYS 256 LIMIT BYTES 128KiB\n\
               BY JSON 'customer_id' SUM JSON 'amount'\n\
               EMIT TO FEED {d}.hourlytotals;"
        )),
        "rbac" => Ok(format!(
            "-- Least-privilege RBAC setup for Role '{role}' in Domain '{d}'\n\
             CREATE ROLE {role};\n\
             GRANT READ, WRITE ON NAMESPACE {d}.* TO ROLE {role};\n\
             DENY WRITE ON NAMESPACE {d}.audit TO ROLE {role};\n\
             EXPLAIN ACCESS FOR ROLE {role} ACTION WRITE ON FEED {d}.events;\n\
             SHOW GRANTS;",
            role = opts.role
        )),
        "legal-hold" => {
            let target = opts
                .target
                .clone()
                .unwrap_or_else(|| format!("{d}.sensitive"));
            Ok(format!(
                "-- Encrypted Feed with Legal Hold protection\n\
                 CREATE FEED {target} ENCRYPTED;\n\
                 SET LEGAL HOLD ON FEED {target} REASON 'compliance-hold';\n\
                 SHOW LEGAL HOLDS;\n\
                 DESCRIBE FEED {target};"
            ))
        }
        other => bail!("unknown recipe '{other}'; run `wwctl recipe list`"),
    }
}

fn statement_complete(statement: &str) -> bool {
    let mut quoted = false;
    let mut last_unquoted = None;
    let mut chars = statement.chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '\'' if quoted && chars.peek() == Some(&'\'') => {
                chars.next();
            }
            '\'' => quoted = !quoted,
            '-' if !quoted && chars.peek() == Some(&'-') => {
                chars.next();
                for skipped in chars.by_ref() {
                    if skipped == '\n' {
                        break;
                    }
                }
            }
            character if !quoted && !character.is_whitespace() => last_unquoted = Some(character),
            _ => {}
        }
    }
    !quoted && last_unquoted == Some(';')
}

fn format_cell(value: &Value) -> String {
    match value {
        Value::Null => "-".to_owned(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => truncate_cell(s, 40),
        Value::Array(arr) => format!("[{}]", arr.len()),
        Value::Object(map) => {
            if let Some(name) = map.get("name").and_then(Value::as_str) {
                truncate_cell(name, 40)
            } else {
                truncate_cell(&serde_json::to_string(value).unwrap_or_default(), 40)
            }
        }
    }
}

fn truncate_cell(text: &str, max: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= max {
        text.to_owned()
    } else {
        let mut out: String = chars[..max.saturating_sub(3)].iter().collect();
        out.push_str("...");
        out
    }
}

fn format_value_as_table(value: &Value) -> Option<String> {
    let rows = value.as_array()?;
    if rows.is_empty() {
        return Some("(0 rows)".to_owned());
    }
    if !rows.iter().all(Value::is_object) {
        return None;
    }
    let priority = [
        "name",
        "node",
        "scope_kind",
        "feed",
        "role",
        "namespace",
        "effect",
        "actions",
        "status",
        "stage",
        "endpoint",
        "encrypted",
        "reason",
        "policy",
        "effective_schema",
        "created_at_ns",
    ];
    let mut keys: Vec<String> = Vec::new();
    for p in priority {
        if rows
            .iter()
            .any(|r| r.as_object().is_some_and(|m| m.contains_key(p)))
        {
            keys.push(p.to_owned());
        }
    }
    if keys.len() < 6 {
        for row in rows {
            if let Some(map) = row.as_object() {
                for key in map.keys() {
                    if !keys.contains(key) && keys.len() < 6 {
                        keys.push(key.clone());
                    }
                }
            }
        }
    }
    if keys.is_empty() {
        return None;
    }
    let mut widths: Vec<usize> = keys.iter().map(String::len).collect();
    let mut grid: Vec<Vec<String>> = Vec::with_capacity(rows.len());
    for row in rows {
        let map = row.as_object()?;
        let mut line = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            let cell = map
                .get(key)
                .map(format_cell)
                .unwrap_or_else(|| "-".to_owned());
            widths[i] = widths[i].max(cell.len());
            line.push(cell);
        }
        grid.push(line);
    }
    let mut out = String::new();
    let format_row = |cells: &[String]| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{:width$}", c, width = widths[i]))
            .collect::<Vec<_>>()
            .join(" | ")
    };
    out.push_str(&format_row(&keys));
    out.push('\n');
    let sep: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    out.push_str(&sep.join("-+-"));
    for line in &grid {
        out.push('\n');
        out.push_str(&format_row(line));
    }
    out.push_str(&format!("\n({} row(s))", grid.len()));
    Some(out)
}

fn print_execution(execution: &ControlExecution, json: bool, table: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(execution)?);
        return Ok(());
    }
    for result in &execution.results {
        println!("{}: {}", result.statement, result.message);
        if !result.data.is_null() {
            if table {
                if let Some(rendered) = format_value_as_table(&result.data) {
                    println!("{rendered}");
                    continue;
                }
            }
            println!("{}", serde_json::to_string_pretty(&result.data)?);
        }
    }
    println!("revision: {} ({})", execution.revision, execution.authority);
    if !execution.warning.is_empty() {
        println!("warning: {}", execution.warning);
    }
    Ok(())
}

fn print_help() {
    println!(
        "wwctl - authenticated Whitewater Admin API shell & WCL helper CLI\n\n\
         Usage:\n\
         \x20 wwctl [--endpoint URL] [--api-key KEY]\n\
         \x20 wwctl [--endpoint URL] [--api-key KEY] --execute \"WCL;\"\n\
         \x20 wwctl [--endpoint URL] [--api-key KEY] --file commands.wcl\n\
         \x20 wwctl validate (-e \"WCL;\" | -f commands.wcl)       Offline syntax check + hints\n\
         \x20 wwctl cheat [topic]                                Offline WCL quick reference\n\
         \x20 wwctl recipe <name> [--domain D] [--target T] ...  Generate ready-to-run WCL\n\
         \x20 wwctl doctor [--json]                              Cluster health & Advisor summary\n\
         \x20 wwctl read --feed NAME [--tail] [--limit N]        Read records from a Feed\n\
         \x20 wwctl write --writer NAME --session-epoch N ...    Append a record to a Feed\n\n\
         Options:\n\
         \x20 --json                Print complete JSON responses\n\
         \x20 --table / --no-table  Toggle ASCII table rendering for SHOW results (default: on)\n\
         \x20 -e, --execute WCL     Execute one WCL script and exit\n\
         \x20 -f, --file PATH       Execute a WCL file and exit\n\n\
         Environment:\n\
         \x20 WHITEWATER_ENDPOINT  Defaults to http://127.0.0.1:7071\n\
         \x20 WHITEWATER_API_KEY   Admin API Bearer key"
    );
}

fn print_shell_help() {
    println!(
        "Enter WCL ending with a semicolon. Multi-line statements and `--` comments are supported.\n\
         \\d [kind]        List resources (domains, feeds, stores, pipes, subs, policies, holds, schemas, nodes, audit...)\n\
         \\desc KIND NAME  Describe a resource (e.g. \\desc feed orders.events)\n\
         \\retention ...   Inspect or set retention (e.g. \\retention orders.events 1w 50GiB)\n\
         \\check <WCL>     Validate WCL syntax locally without executing\n\
         \\cheat [topic]   Show inline WCL reference (retention, stores, pipes, indexes, security...)\n\
         \\doctor          Run live cluster health + Operations Advisor summary\n\
         \\table           Toggle ASCII table output for SHOW results\n\
         \\json            Toggle full JSON output\n\
         \\g               Execute the buffered statement without a trailing semicolon\n\
         \\clear           Clear the buffered statement\n\
         \\help            Show this help\n\
         \\quit            Exit the shell"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_complete_statements_without_terminating_inside_quotes_or_comments() {
        assert!(statement_complete("SHOW FEEDS;"));
        assert!(!statement_complete("SHOW FEEDS"));
        assert!(!statement_complete("SEEK READER audit TO CURSOR 'abc;def'"));
        assert!(statement_complete("SEEK READER audit TO CURSOR 'abc;def';"));
        assert!(!statement_complete("-- comment with ; inside\nSHOW FEEDS"));
        assert!(statement_complete("-- comment\nSHOW FEEDS; -- trailing"));
    }

    #[test]
    fn parses_temporary_reader_modes() {
        let options = CliOptions::parse(vec![
            "read".to_owned(),
            "--api-key".to_owned(),
            "development-key-long-enough".to_owned(),
            "--feed".to_owned(),
            "orders.events".to_owned(),
            "--tail".to_owned(),
            "--limit".to_owned(),
            "5".to_owned(),
            "--wait".to_owned(),
            "1000".to_owned(),
            "--payload-only".to_owned(),
        ])
        .unwrap()
        .unwrap();
        let read = options.read.unwrap();
        assert_eq!(read.feed, "orders.events");
        assert_eq!(read.limit, Some(5));
        assert_eq!(read.wait_ms, Some(1000));
        assert!(read.tail);
        assert!(read.payload_only);
        assert!(CliOptions::parse(vec![
            "read".to_owned(),
            "--feed".to_owned(),
            "orders.events".to_owned(),
            "--new-only".to_owned(),
            "--after".to_owned(),
            "cursor".to_owned()
        ])
        .is_err());
    }

    #[test]
    fn parses_writer_session_write_mode() {
        let options = CliOptions::parse(vec![
            "write".to_owned(),
            "--api-key".to_owned(),
            "development-key-long-enough".to_owned(),
            "--writer".to_owned(),
            "checkout".to_owned(),
            "--session-epoch".to_owned(),
            "2".to_owned(),
            "--key".to_owned(),
            "order-1".to_owned(),
            "--payload".to_owned(),
            "created".to_owned(),
            "--metadata".to_owned(),
            "trace-id=dHJhY2U=".to_owned(),
        ])
        .unwrap()
        .unwrap();
        let write = options.write.unwrap();
        assert_eq!(write.writer, "checkout");
        assert_eq!(write.session_epoch, 2);
        assert_eq!(write.key, b"order-1");
        assert_eq!(write.payload, b"created");
        assert_eq!(write.metadata["trace-id"], b"trace");
    }

    #[test]
    fn parses_one_shot_and_interactive_modes() {
        let interactive = CliOptions::parse(Vec::<String>::new()).unwrap().unwrap();
        assert!(interactive.script.is_none());

        let one_shot = CliOptions::parse(vec![
            "--api-key".to_owned(),
            "development-key-long-enough".to_owned(),
            "--json".to_owned(),
            "--execute".to_owned(),
            "SHOW FEEDS;".to_owned(),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(one_shot.script.as_deref(), Some("SHOW FEEDS;"));
        assert!(one_shot.json);
    }

    #[test]
    fn parses_helper_subcommands_validate_cheat_recipe_doctor() {
        let val = CliOptions::parse(vec![
            "validate".to_owned(),
            "-e".to_owned(),
            "CREATE DOMAIN orders;".to_owned(),
        ])
        .unwrap()
        .unwrap();
        assert!(val.validate);
        assert_eq!(val.script.as_deref(), Some("CREATE DOMAIN orders;"));

        let cheat = CliOptions::parse(vec!["cheat".to_owned(), "retention".to_owned()])
            .unwrap()
            .unwrap();
        assert_eq!(cheat.cheat, Some(Some("retention".to_owned())));

        let recipe = CliOptions::parse(vec![
            "recipe".to_owned(),
            "retention".to_owned(),
            "--target".to_owned(),
            "orders.events".to_owned(),
            "--expire".to_owned(),
            "1w".to_owned(),
            "--max-bytes".to_owned(),
            "50GiB".to_owned(),
        ])
        .unwrap()
        .unwrap();
        let rendered = render_recipe(recipe.recipe.as_ref().unwrap()).unwrap();
        assert!(rendered.contains("EXPIRE AFTER 1w"));
        assert!(rendered.contains("MAX RETAINED BYTES 50GiB"));
        assert!(parse_wcl(&rendered).is_ok());

        let doc = CliOptions::parse(vec!["doctor".to_owned()])
            .unwrap()
            .unwrap();
        assert!(doc.doctor);
    }

    #[test]
    fn all_recipes_produce_valid_wcl() {
        for name in [
            "retention",
            "pipeline",
            "store",
            "enrich",
            "window",
            "rbac",
            "legal-hold",
        ] {
            let opts = RecipeOptions {
                name: name.to_owned(),
                domain: "shop".to_owned(),
                target: None,
                expire: "1w".to_owned(),
                tier: Some("30m".to_owned()),
                max_bytes: Some("10GiB".to_owned()),
                role: "shop.worker".to_owned(),
            };
            let wcl = render_recipe(&opts).unwrap();
            let cmds =
                parse_wcl(&wcl).unwrap_or_else(|e| panic!("recipe {name} invalid: {e}\n{wcl}"));
            assert!(!cmds.is_empty(), "recipe {name} produced no commands");
        }
    }

    #[test]
    fn shell_shortcuts_and_suggestions_and_table_formatter_work() {
        assert_eq!(resolve_d_shortcut(Some("feeds")).unwrap(), "SHOW FEEDS;");
        assert_eq!(
            resolve_d_shortcut(Some("policies")).unwrap(),
            "SHOW HISTORY POLICIES;"
        );
        assert_eq!(
            resolve_retention_shortcut(&["orders.events", "1w", "50GiB"]).unwrap(),
            "SET HISTORY POLICY ON FEED orders.events EXPIRE AFTER 1w MAX RETAINED BYTES 50GiB;"
        );
        assert_eq!(
            resolve_retention_shortcut(&["orders", "drop"]).unwrap(),
            "DROP HISTORY POLICY ON DOMAIN orders;"
        );
        assert!(suggest_wcl_fix("DELETE FEED orders.events;", "unsupported").is_some());
        assert!(suggest_wcl_fix("LIST FEEDS;", "unsupported").is_some());
        assert!(suggest_wcl_fix(
            "SET HISTORY POLICY ON FEED f EXPIRE AFTER 7;",
            "duration invalid"
        )
        .is_some());

        let data = serde_json::json!([
            {"name": "orders.events", "status": "active", "encrypted": false},
            {"name": "orders.pii", "status": "active", "encrypted": true}
        ]);
        let table = format_value_as_table(&data).unwrap();
        assert!(table.contains("orders.events"));
        assert!(table.contains("(2 row(s))"));
    }
}
