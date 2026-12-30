use super::events::{EVENT_SCHEMA_VERSION, GateDomainEvent, GateEventPayload};
use super::types::{
    JobProvenance, PressureState, PriorityClass, QosTier, QueueBlockReason, SlotRole,
    WorkerVisibility,
};
use cel::objects::Key;
use cel::{Context, Env, ExecutionError, Program, RuntimeOptions, Value};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

const CEL_MAX_ITERATIONS: u64 = 256;

/// Documented top-level variable identifiers accepted by CEL subscriber queries.
pub const KNOWN_EVENT_IDENTIFIERS: &[&str] = &[
    // Envelope
    "schema_version",
    "seq",
    "timestamp_ms",
    "kind",
    // Native CEL Duration fields (`duration("5m")`)
    "elapsed",
    "idle_for",
    "wait",
    "duration",
    "cpu",
    "demote_after",
    // Millisecond integer counterparts
    "elapsed_ms",
    "idle_for_ms",
    "wait_ms",
    "duration_ms",
    "cpu_ms",
    "demote_after_ms",
    // Pressure fields
    "from",
    "to",
    "raw_state",
    "reasons",
    "swapin_mib_per_s",
    "swapout_mib_per_s",
    "swap_headroom_gib",
    // Slot / holder / queue fields
    "slot_id",
    "request_id",
    "pid",
    "ancestor_slot_id",
    "ancestor_pid",
    "role",
    "qos",
    "priority_class",
    "command",
    "active_slots",
    "slot_limit",
    "active_heavy_slots",
    "heavy_slot_limit",
    "key",
    "position",
    "queue_len",
    "depth",
    "threshold",
    "interactive_queued",
    "normal_queued",
    "batch_queued",
    "blocked_by",
    "exit_code",
    "peak_rss_bytes",
    "rss_bytes",
    "cpu_pct",
    "same_repo_waiters",
    "worker_visibility",
    // Jobserver fields
    "recovered_tokens",
    "in_use",
    "target",
    // Supervisor audit fields
    "action",
    "actor",
    "reason",
    "detail",
    // Provenance fields (top-level shortcuts + nested `provenance` map)
    "cwd",
    "repo_root",
    "tool",
    "subcommand",
    "initiator",
    "label",
    "provenance",
];

/// Built-in CEL type names that may appear in `type(x) == string` expressions.
const CEL_BUILTIN_TYPE_IDENTS: &[&str] = &[
    "int",
    "uint",
    "double",
    "string",
    "bool",
    "bytes",
    "list",
    "map",
    "null_type",
    "type",
];

/// Errors returned while compiling or validating a subscriber `--where` CEL predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryCompileError {
    Parse(String),
    UnknownIdentifier { name: String },
    NonBooleanResult { got: String },
    Evaluation { detail: String },
}

impl fmt::Display for QueryCompileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(msg) => write!(f, "invalid CEL query syntax: {msg}"),
            Self::UnknownIdentifier { name } => write!(
                f,
                "unknown event field '{name}' in CEL query (check field spelling against event schema)"
            ),
            Self::NonBooleanResult { got } => {
                write!(f, "CEL query must evaluate to bool, got {got}")
            }
            Self::Evaluation { detail } => {
                write!(f, "invalid CEL query expression: {detail}")
            }
        }
    }
}

impl std::error::Error for QueryCompileError {}

/// Compiled, schema-validated CEL predicate used to filter [`GateDomainEvent`] streams server-side.
pub struct CompiledEventQuery {
    raw_expr: String,
    cooldown_ms: u64,
    env: Arc<Env>,
    program: Program,
}

impl fmt::Debug for CompiledEventQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledEventQuery")
            .field("raw_expr", &self.raw_expr)
            .field("cooldown_ms", &self.cooldown_ms)
            .finish_non_exhaustive()
    }
}

impl CompiledEventQuery {
    /// Compile and validate a CEL boolean predicate. `None` or whitespace-only input compiles
    /// as `"true"` (matches all events).
    pub fn compile(raw_expr: Option<&str>, cooldown_ms: u64) -> Result<Self, QueryCompileError> {
        let normalized = raw_expr
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("true")
            .to_string();

        let mut env = Env::stdlib();
        env.set_options(RuntimeOptions::default().with_max_iterations(CEL_MAX_ITERATIONS));
        let env = Arc::new(env);

        let program = env
            .compile(&normalized)
            .map_err(|err| QueryCompileError::Parse(err.to_string()))?;

        // 1. Validate every referenced top-level variable against the documented event schema.
        let mut unknown: Vec<String> = program
            .references()
            .variables()
            .into_iter()
            .filter(|name| {
                !KNOWN_EVENT_IDENTIFIERS.contains(name) && !CEL_BUILTIN_TYPE_IDENTS.contains(name)
            })
            .map(ToOwned::to_owned)
            .collect();
        unknown.sort_unstable();
        if let Some(name) = unknown.into_iter().next() {
            return Err(QueryCompileError::UnknownIdentifier { name });
        }

        let query = Self {
            raw_expr: normalized,
            cooldown_ms,
            env,
            program,
        };

        // 2. Dry-run across all 10 canonical event prototypes so unknown functions, type
        //    mismatches, and non-boolean results fail fast at subscribe time.
        for sample in probe_events() {
            let ctx = build_event_context(&query.env, &sample);
            match query.program.execute(&ctx) {
                Ok(Value::Bool(_)) => {}
                Ok(other) => {
                    return Err(QueryCompileError::NonBooleanResult {
                        got: cel_value_type_name(&other).to_string(),
                    });
                }
                Err(ExecutionError::UndeclaredReference(name)) => {
                    return Err(QueryCompileError::Evaluation {
                        detail: format!("undeclared function or identifier '{name}'"),
                    });
                }
                Err(err) => {
                    return Err(QueryCompileError::Evaluation {
                        detail: err.to_string(),
                    });
                }
            }
        }

        Ok(query)
    }

    pub fn raw_expr(&self) -> &str {
        &self.raw_expr
    }

    pub fn cooldown_ms(&self) -> u64 {
        self.cooldown_ms
    }

    /// Evaluate the compiled CEL predicate against a single event.
    pub fn matches(&self, event: &GateDomainEvent) -> bool {
        let ctx = build_event_context(&self.env, event);
        matches!(self.program.execute(&ctx), Ok(Value::Bool(true)))
    }
}

/// Pure per-event-kind cooldown gate for an individual subscriber stream.
#[derive(Debug, Clone, Default)]
pub struct SubscriberCooldown {
    cooldown_ms: u64,
    last_sent_ms: BTreeMap<&'static str, u64>,
}

impl SubscriberCooldown {
    pub fn new(cooldown_ms: u64) -> Self {
        Self {
            cooldown_ms,
            last_sent_ms: BTreeMap::new(),
        }
    }

    /// Returns `true` and records `timestamp_ms` if an event of `kind` is allowed past the
    /// configured per-kind cooldown window.
    pub fn allow(&mut self, kind: &'static str, timestamp_ms: u64) -> bool {
        if self.cooldown_ms == 0 {
            return true;
        }
        if let Some(&prev) = self.last_sent_ms.get(kind) {
            if timestamp_ms.saturating_sub(prev) < self.cooldown_ms {
                return false;
            }
        }
        self.last_sent_ms.insert(kind, timestamp_ms);
        true
    }
}

fn cel_value_type_name(val: &Value) -> &'static str {
    match val {
        Value::List(_) => "list",
        Value::Map(_) => "map",
        Value::Function(_, _) => "function",
        Value::Int(_) => "int",
        Value::UInt(_) => "uint",
        Value::Float(_) => "double",
        Value::String(_) => "string",
        Value::Bytes(_) => "bytes",
        Value::Bool(_) => "bool",
        Value::Duration(_) => "duration",
        Value::Timestamp(_) => "timestamp",
        Value::Null => "null",
        _ => "value",
    }
}

fn ms_to_cel_duration(ms: u64) -> Value {
    let clamped = i64::try_from(ms).unwrap_or(i64::MAX);
    Value::Duration(chrono::Duration::milliseconds(clamped))
}

fn provenance_map(prov: &JobProvenance) -> HashMap<Key, Value> {
    HashMap::from([
        (
            Key::from("cwd"),
            Value::from(prov.cwd.clone().unwrap_or_default()),
        ),
        (
            Key::from("repo_root"),
            Value::from(prov.repo_root.clone().unwrap_or_default()),
        ),
        (
            Key::from("tool"),
            Value::from(prov.tool.clone().unwrap_or_default()),
        ),
        (
            Key::from("subcommand"),
            Value::from(prov.subcommand.clone().unwrap_or_default()),
        ),
        (
            Key::from("initiator"),
            Value::from(prov.initiator.clone().unwrap_or_default()),
        ),
        (
            Key::from("label"),
            Value::from(prov.label.clone().unwrap_or_default()),
        ),
    ])
}

fn bind_provenance(ctx: &mut Context<'_, '_>, prov: &JobProvenance) {
    ctx.add_variable_from_value("cwd", prov.cwd.clone().unwrap_or_default());
    ctx.add_variable_from_value("repo_root", prov.repo_root.clone().unwrap_or_default());
    ctx.add_variable_from_value("tool", prov.tool.clone().unwrap_or_default());
    ctx.add_variable_from_value("subcommand", prov.subcommand.clone().unwrap_or_default());
    ctx.add_variable_from_value("initiator", prov.initiator.clone().unwrap_or_default());
    ctx.add_variable_from_value("label", prov.label.clone().unwrap_or_default());
    ctx.add_variable_from_value("provenance", provenance_map(prov));
}

fn build_event_context(env: &Arc<Env>, event: &GateDomainEvent) -> Context<'static, 'static> {
    let mut ctx = Context::with_env(Arc::clone(env));
    let _ = ctx.add_function("glob", |text: Arc<String>, pattern: Arc<String>| -> bool {
        glob_match::glob_match(pattern.as_str(), text.as_str())
    });

    // Envelope fields
    ctx.add_variable_from_value("schema_version", i64::from(event.schema_version));
    ctx.add_variable_from_value("seq", event.seq as i64);
    ctx.add_variable_from_value("timestamp_ms", event.timestamp_ms as i64);
    ctx.add_variable_from_value("kind", event.kind().to_string());

    // Typed defaults for every schema identifier so predicates combining fields across event
    // kinds never fail with undeclared-variable or type errors.
    let zero_dur = ms_to_cel_duration(0);
    ctx.add_variable_from_value("elapsed", zero_dur.clone());
    ctx.add_variable_from_value("idle_for", zero_dur.clone());
    ctx.add_variable_from_value("wait", zero_dur.clone());
    ctx.add_variable_from_value("duration", zero_dur.clone());
    ctx.add_variable_from_value("cpu", zero_dur.clone());
    ctx.add_variable_from_value("demote_after", zero_dur);
    ctx.add_variable_from_value("elapsed_ms", 0_i64);
    ctx.add_variable_from_value("idle_for_ms", 0_i64);
    ctx.add_variable_from_value("wait_ms", 0_i64);
    ctx.add_variable_from_value("duration_ms", 0_i64);
    ctx.add_variable_from_value("cpu_ms", 0_i64);
    ctx.add_variable_from_value("demote_after_ms", 0_i64);

    ctx.add_variable_from_value("from", String::new());
    ctx.add_variable_from_value("to", String::new());
    ctx.add_variable_from_value("raw_state", String::new());
    ctx.add_variable_from_value("reasons", Vec::<String>::new());
    ctx.add_variable_from_value("swapin_mib_per_s", 0.0_f64);
    ctx.add_variable_from_value("swapout_mib_per_s", 0.0_f64);
    ctx.add_variable_from_value("swap_headroom_gib", 0.0_f64);

    ctx.add_variable_from_value("slot_id", 0_i64);
    ctx.add_variable_from_value("request_id", 0_i64);
    ctx.add_variable_from_value("pid", 0_i64);
    ctx.add_variable_from_value("ancestor_slot_id", 0_i64);
    ctx.add_variable_from_value("ancestor_pid", 0_i64);
    ctx.add_variable_from_value("role", String::new());
    ctx.add_variable_from_value("qos", String::new());
    ctx.add_variable_from_value("priority_class", String::new());
    ctx.add_variable_from_value("command", String::new());
    ctx.add_variable_from_value("active_slots", 0_i64);
    ctx.add_variable_from_value("slot_limit", 0_i64);
    ctx.add_variable_from_value("active_heavy_slots", 0_i64);
    ctx.add_variable_from_value("heavy_slot_limit", 0_i64);
    ctx.add_variable_from_value("key", String::new());
    ctx.add_variable_from_value("position", 0_i64);
    ctx.add_variable_from_value("queue_len", 0_i64);
    ctx.add_variable_from_value("depth", 0_i64);
    ctx.add_variable_from_value("threshold", 0_i64);
    ctx.add_variable_from_value("interactive_queued", 0_i64);
    ctx.add_variable_from_value("normal_queued", 0_i64);
    ctx.add_variable_from_value("batch_queued", 0_i64);
    ctx.add_variable_from_value("blocked_by", String::new());
    ctx.add_variable_from_value("exit_code", -1_i64);
    ctx.add_variable_from_value("peak_rss_bytes", 0_i64);
    ctx.add_variable_from_value("rss_bytes", 0_i64);
    ctx.add_variable_from_value("cpu_pct", 0.0_f64);
    ctx.add_variable_from_value("same_repo_waiters", 0_i64);
    ctx.add_variable_from_value("worker_visibility", String::new());

    ctx.add_variable_from_value("recovered_tokens", 0_i64);
    ctx.add_variable_from_value("in_use", 0_i64);
    ctx.add_variable_from_value("target", 0_i64);

    ctx.add_variable_from_value("action", String::new());
    ctx.add_variable_from_value("actor", String::new());
    ctx.add_variable_from_value("reason", String::new());
    ctx.add_variable_from_value("detail", String::new());

    bind_provenance(&mut ctx, &JobProvenance::default());

    match &event.payload {
        GateEventPayload::PressureChanged {
            from,
            to,
            raw_state,
            reasons,
            swapin_mib_per_s,
            swapout_mib_per_s,
            swap_headroom_gib,
        } => {
            ctx.add_variable_from_value("from", from.to_string());
            ctx.add_variable_from_value("to", to.to_string());
            ctx.add_variable_from_value("raw_state", raw_state.to_string());
            ctx.add_variable_from_value("reasons", reasons.clone());
            ctx.add_variable_from_value("swapin_mib_per_s", *swapin_mib_per_s);
            ctx.add_variable_from_value("swapout_mib_per_s", *swapout_mib_per_s);
            ctx.add_variable_from_value("swap_headroom_gib", swap_headroom_gib.unwrap_or(-1.0_f64));
        }
        GateEventPayload::SlotGranted {
            slot_id,
            pid,
            role,
            qos,
            priority_class,
            command,
            wait_ms,
            active_slots,
            slot_limit,
            provenance,
        } => {
            ctx.add_variable_from_value("slot_id", *slot_id as i64);
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("role", role.to_string());
            ctx.add_variable_from_value("qos", qos.to_string());
            ctx.add_variable_from_value("priority_class", priority_class.to_string());
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("wait", ms_to_cel_duration(*wait_ms));
            ctx.add_variable_from_value("wait_ms", *wait_ms as i64);
            ctx.add_variable_from_value("active_slots", *active_slots as i64);
            ctx.add_variable_from_value("slot_limit", *slot_limit as i64);
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::SlotReleased {
            slot_id,
            pid,
            role,
            priority_class,
            command,
            wait_ms,
            duration_ms,
            exit_code,
            peak_rss_bytes,
            cpu_ms,
            provenance,
        } => {
            ctx.add_variable_from_value("slot_id", *slot_id as i64);
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("role", role.to_string());
            ctx.add_variable_from_value("priority_class", priority_class.to_string());
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("wait", ms_to_cel_duration(*wait_ms));
            ctx.add_variable_from_value("wait_ms", *wait_ms as i64);
            ctx.add_variable_from_value("duration", ms_to_cel_duration(*duration_ms));
            ctx.add_variable_from_value("duration_ms", *duration_ms as i64);
            ctx.add_variable_from_value("exit_code", exit_code.map(i64::from).unwrap_or(-1_i64));
            ctx.add_variable_from_value("peak_rss_bytes", peak_rss_bytes.unwrap_or(0) as i64);
            let cpu_val = cpu_ms.unwrap_or(0);
            ctx.add_variable_from_value("cpu", ms_to_cel_duration(cpu_val));
            ctx.add_variable_from_value("cpu_ms", cpu_val as i64);
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::SlotReentrant {
            pid,
            command,
            ancestor_slot_id,
            ancestor_pid,
            provenance,
        } => {
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("ancestor_slot_id", *ancestor_slot_id as i64);
            ctx.add_variable_from_value("ancestor_pid", i64::from(*ancestor_pid));
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::HolderStalled {
            slot_id,
            pid,
            role,
            priority_class,
            command,
            elapsed_ms,
            idle_for_ms,
            cpu_pct,
            rss_bytes,
            same_repo_waiters,
            worker_visibility,
            provenance,
        } => {
            ctx.add_variable_from_value("slot_id", *slot_id as i64);
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("role", role.to_string());
            ctx.add_variable_from_value("priority_class", priority_class.to_string());
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("elapsed", ms_to_cel_duration(*elapsed_ms));
            ctx.add_variable_from_value("elapsed_ms", *elapsed_ms as i64);
            ctx.add_variable_from_value("idle_for", ms_to_cel_duration(*idle_for_ms));
            ctx.add_variable_from_value("idle_for_ms", *idle_for_ms as i64);
            ctx.add_variable_from_value("cpu_pct", cpu_pct.unwrap_or(0.0_f64));
            ctx.add_variable_from_value("rss_bytes", rss_bytes.unwrap_or(0) as i64);
            ctx.add_variable_from_value("same_repo_waiters", *same_repo_waiters as i64);
            ctx.add_variable_from_value("worker_visibility", worker_visibility.to_string());
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::QueueWaitExceeded {
            request_id,
            pid,
            priority_class,
            command,
            wait_ms,
            position,
            queue_len,
            blocked_by,
            provenance,
        } => {
            ctx.add_variable_from_value("request_id", *request_id as i64);
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("priority_class", priority_class.to_string());
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("wait", ms_to_cel_duration(*wait_ms));
            ctx.add_variable_from_value("wait_ms", *wait_ms as i64);
            ctx.add_variable_from_value("position", *position as i64);
            ctx.add_variable_from_value("queue_len", *queue_len as i64);
            ctx.add_variable_from_value(
                "blocked_by",
                blocked_by.map_or_else(String::new, |b| b.to_string()),
            );
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::QueueDepthCrossed {
            depth,
            threshold,
            active_slots,
            slot_limit,
            interactive_queued,
            normal_queued,
            batch_queued,
        } => {
            ctx.add_variable_from_value("depth", *depth as i64);
            ctx.add_variable_from_value("threshold", *threshold as i64);
            ctx.add_variable_from_value("active_slots", *active_slots as i64);
            ctx.add_variable_from_value("slot_limit", *slot_limit as i64);
            ctx.add_variable_from_value("interactive_queued", *interactive_queued as i64);
            ctx.add_variable_from_value("normal_queued", *normal_queued as i64);
            ctx.add_variable_from_value("batch_queued", *batch_queued as i64);
        }
        GateEventPayload::JobserverLeaksRecovered {
            recovered_tokens,
            in_use,
            target,
        } => {
            ctx.add_variable_from_value("recovered_tokens", *recovered_tokens as i64);
            ctx.add_variable_from_value("in_use", *in_use as i64);
            ctx.add_variable_from_value("target", *target as i64);
        }
        GateEventPayload::FastLaneDemoted {
            slot_id,
            pid,
            priority_class,
            command,
            key,
            elapsed_ms,
            demote_after_ms,
            active_heavy_slots,
            heavy_slot_limit,
            provenance,
        } => {
            ctx.add_variable_from_value("slot_id", *slot_id as i64);
            ctx.add_variable_from_value("pid", i64::from(*pid));
            ctx.add_variable_from_value("priority_class", priority_class.to_string());
            ctx.add_variable_from_value("command", command.clone());
            ctx.add_variable_from_value("key", key.clone());
            ctx.add_variable_from_value("elapsed", ms_to_cel_duration(*elapsed_ms));
            ctx.add_variable_from_value("elapsed_ms", *elapsed_ms as i64);
            ctx.add_variable_from_value("demote_after", ms_to_cel_duration(*demote_after_ms));
            ctx.add_variable_from_value("demote_after_ms", *demote_after_ms as i64);
            ctx.add_variable_from_value("active_heavy_slots", *active_heavy_slots as i64);
            ctx.add_variable_from_value("heavy_slot_limit", *heavy_slot_limit as i64);
            bind_provenance(&mut ctx, provenance);
        }
        GateEventPayload::SupervisorChanged {
            action,
            actor,
            reason,
            detail,
        } => {
            ctx.add_variable_from_value("action", action.clone());
            ctx.add_variable_from_value("actor", actor.clone());
            ctx.add_variable_from_value("reason", reason.clone());
            ctx.add_variable_from_value("detail", detail.clone());
        }
    }

    ctx
}

fn probe_events() -> Vec<GateDomainEvent> {
    let prov = JobProvenance {
        cwd: Some("/work/repo".to_string()),
        repo_root: Some("/work/repo".to_string()),
        tool: Some("cargo".to_string()),
        subcommand: Some("test".to_string()),
        initiator: Some("agent".to_string()),
        label: Some("probe".to_string()),
    };
    let payloads = vec![
        GateEventPayload::PressureChanged {
            from: PressureState::Normal,
            to: PressureState::Pressured,
            raw_state: PressureState::Pressured,
            reasons: vec!["swap-in".to_string()],
            swapin_mib_per_s: 40.0,
            swapout_mib_per_s: 12.0,
            swap_headroom_gib: Some(20.0),
        },
        GateEventPayload::SlotGranted {
            slot_id: 1,
            pid: 100,
            role: SlotRole::Primary,
            qos: QosTier::Default,
            priority_class: PriorityClass::Normal,
            command: "cargo test".to_string(),
            wait_ms: 1_000,
            active_slots: 1,
            slot_limit: 2,
            provenance: prov.clone(),
        },
        GateEventPayload::SlotReleased {
            slot_id: 1,
            pid: 100,
            role: SlotRole::Primary,
            priority_class: PriorityClass::Normal,
            command: "cargo test".to_string(),
            wait_ms: 6_000,
            duration_ms: 200,
            exit_code: Some(0),
            peak_rss_bytes: Some(1_000_000),
            cpu_ms: Some(100),
            provenance: prov.clone(),
        },
        GateEventPayload::SlotReentrant {
            pid: 101,
            command: "cargo check".to_string(),
            ancestor_slot_id: 1,
            ancestor_pid: 100,
            provenance: prov.clone(),
        },
        GateEventPayload::HolderStalled {
            slot_id: 1,
            pid: 100,
            role: SlotRole::Primary,
            priority_class: PriorityClass::Normal,
            command: "cargo test".to_string(),
            elapsed_ms: 360_000,
            idle_for_ms: 300_000,
            cpu_pct: Some(0.2),
            rss_bytes: Some(1_000_000),
            same_repo_waiters: 2,
            worker_visibility: WorkerVisibility::LocalSubtree,
            provenance: prov.clone(),
        },
        GateEventPayload::QueueWaitExceeded {
            request_id: 2,
            pid: 102,
            priority_class: PriorityClass::Interactive,
            command: "cargo test".to_string(),
            wait_ms: 45_000,
            position: 1,
            queue_len: 3,
            blocked_by: Some(QueueBlockReason::SlotsFull),
            provenance: prov,
        },
        GateEventPayload::QueueDepthCrossed {
            depth: 6,
            threshold: 5,
            active_slots: 2,
            slot_limit: 2,
            interactive_queued: 1,
            normal_queued: 2,
            batch_queued: 3,
        },
        GateEventPayload::JobserverLeaksRecovered {
            recovered_tokens: 2,
            in_use: 0,
            target: 8,
        },
        GateEventPayload::FastLaneDemoted {
            slot_id: 3,
            pid: 103,
            priority_class: PriorityClass::Normal,
            command: "cargo check".to_string(),
            key: "cargo:check".to_string(),
            elapsed_ms: 10_500,
            demote_after_ms: 10_000,
            active_heavy_slots: 2,
            heavy_slot_limit: 1,
            provenance: JobProvenance {
                tool: Some("cargo".to_string()),
                subcommand: Some("check".to_string()),
                ..JobProvenance::default()
            },
        },
        GateEventPayload::SupervisorChanged {
            action: "set_cap".to_string(),
            actor: "supervisor".to_string(),
            reason: "probe".to_string(),
            detail: "heavy_slots=1".to_string(),
        },
    ];
    payloads
        .into_iter()
        .enumerate()
        .map(|(i, payload)| GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: (i + 1) as u64,
            timestamp_ms: 1_000,
            payload,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn realistic_supervisor_cel_queries_compile_and_match_precisely() {
        let q_stall = CompiledEventQuery::compile(
            Some(r#"kind == "holder.stalled" && elapsed >= duration("5m")"#),
            0,
        )
        .expect("holder.stalled query should compile");

        let stalled_6m = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 1,
            timestamp_ms: 10_000,
            payload: GateEventPayload::HolderStalled {
                slot_id: 1,
                pid: 42,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "cargo test".to_string(),
                elapsed_ms: 6 * 60 * 1_000,
                idle_for_ms: 5 * 60 * 1_000,
                cpu_pct: Some(0.1),
                rss_bytes: Some(10_000),
                same_repo_waiters: 1,
                worker_visibility: WorkerVisibility::LocalSubtree,
                provenance: JobProvenance::default(),
            },
        };
        let stalled_2m = GateDomainEvent {
            payload: GateEventPayload::HolderStalled {
                slot_id: 2,
                pid: 43,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "cargo test".to_string(),
                elapsed_ms: 2 * 60 * 1_000,
                idle_for_ms: 60 * 1_000,
                cpu_pct: Some(0.1),
                rss_bytes: Some(10_000),
                same_repo_waiters: 0,
                worker_visibility: WorkerVisibility::LocalSubtree,
                provenance: JobProvenance::default(),
            },
            ..stalled_6m.clone()
        };
        assert!(q_stall.matches(&stalled_6m));
        assert!(!q_stall.matches(&stalled_2m));

        // Misclassified shim query using `duration` variable alongside `duration(...)` constructor
        // and `exit_code == 0` so fast-failing heavy builds do not false-alarm.
        let q_shim = CompiledEventQuery::compile(
            Some(r#"kind == "slot.released" && exit_code == 0 && duration < duration("500ms") && wait > duration("5s")"#),
            0,
        )
        .expect("slot.released query should compile");

        let fast_after_long_wait = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 2,
            timestamp_ms: 20_000,
            payload: GateEventPayload::SlotReleased {
                slot_id: 3,
                pid: 50,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "nix eval .#foo".to_string(),
                wait_ms: 8_000,
                duration_ms: 120,
                exit_code: Some(0),
                peak_rss_bytes: None,
                cpu_ms: None,
                provenance: JobProvenance {
                    tool: Some("nix".to_string()),
                    subcommand: Some("eval".to_string()),
                    ..JobProvenance::default()
                },
            },
        };
        let fast_failed_build = GateDomainEvent {
            payload: GateEventPayload::SlotReleased {
                slot_id: 5,
                pid: 52,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "nix flake check".to_string(),
                wait_ms: 8_000,
                duration_ms: 104,
                exit_code: Some(1),
                peak_rss_bytes: None,
                cpu_ms: None,
                provenance: JobProvenance::default(),
            },
            ..fast_after_long_wait.clone()
        };
        let killed_without_exit_code = GateDomainEvent {
            payload: GateEventPayload::SlotReleased {
                slot_id: 6,
                pid: 53,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "nix flake check".to_string(),
                wait_ms: 8_000,
                duration_ms: 104,
                exit_code: None,
                peak_rss_bytes: None,
                cpu_ms: None,
                provenance: JobProvenance::default(),
            },
            ..fast_after_long_wait.clone()
        };
        let slow_build = GateDomainEvent {
            payload: GateEventPayload::SlotReleased {
                slot_id: 4,
                pid: 51,
                role: SlotRole::Primary,
                priority_class: PriorityClass::Normal,
                command: "cargo build".to_string(),
                wait_ms: 8_000,
                duration_ms: 12_000,
                exit_code: Some(0),
                peak_rss_bytes: None,
                cpu_ms: None,
                provenance: JobProvenance::default(),
            },
            ..fast_after_long_wait.clone()
        };
        assert!(q_shim.matches(&fast_after_long_wait));
        assert!(!q_shim.matches(&fast_failed_build));
        assert!(!q_shim.matches(&killed_without_exit_code));
        assert!(!q_shim.matches(&slow_build));
        assert!(!q_shim.matches(&stalled_6m));

        // Glob helper query on pressure transitions.
        let q_pressure = CompiledEventQuery::compile(
            Some(r#"glob(kind, "pressure.*") && to in ["pressured", "critical"]"#),
            0,
        )
        .expect("glob pressure query should compile");

        let to_pressured = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 3,
            timestamp_ms: 30_000,
            payload: GateEventPayload::PressureChanged {
                from: PressureState::Elevated,
                to: PressureState::Pressured,
                raw_state: PressureState::Pressured,
                reasons: vec!["swap-in".to_string()],
                swapin_mib_per_s: 45.0,
                swapout_mib_per_s: 10.0,
                swap_headroom_gib: Some(15.0),
            },
        };
        let to_normal = GateDomainEvent {
            payload: GateEventPayload::PressureChanged {
                from: PressureState::Elevated,
                to: PressureState::Normal,
                raw_state: PressureState::Normal,
                reasons: Vec::new(),
                swapin_mib_per_s: 0.0,
                swapout_mib_per_s: 0.0,
                swap_headroom_gib: Some(80.0),
            },
            ..to_pressured.clone()
        };
        assert!(q_pressure.matches(&to_pressured));
        assert!(!q_pressure.matches(&to_normal));
        assert!(!q_pressure.matches(&fast_after_long_wait));
    }

    #[test]
    fn query_compilation_rejects_unknown_identifiers_and_non_boolean_expressions() {
        let typo = CompiledEventQuery::compile(Some(r#"elapsd > duration("1s")"#), 0);
        assert_eq!(
            typo.unwrap_err(),
            QueryCompileError::UnknownIdentifier {
                name: "elapsd".to_string()
            }
        );

        let non_bool_str = CompiledEventQuery::compile(Some(r#""hello""#), 0);
        assert_eq!(
            non_bool_str.unwrap_err(),
            QueryCompileError::NonBooleanResult {
                got: "string".to_string()
            }
        );

        let non_bool_int = CompiledEventQuery::compile(Some("1 + 2"), 0);
        assert_eq!(
            non_bool_int.unwrap_err(),
            QueryCompileError::NonBooleanResult {
                got: "int".to_string()
            }
        );

        let non_bool_field = CompiledEventQuery::compile(Some("kind"), 0);
        assert_eq!(
            non_bool_field.unwrap_err(),
            QueryCompileError::NonBooleanResult {
                got: "string".to_string()
            }
        );

        let bad_types = CompiledEventQuery::compile(Some("elapsed > 5"), 0);
        assert!(matches!(
            bad_types.unwrap_err(),
            QueryCompileError::Evaluation { .. }
        ));
    }

    #[test]
    fn fast_lane_demoted_query_compiles_and_matches() {
        let q = CompiledEventQuery::compile(
            Some(
                r#"kind == "fast_lane.demoted" && key == "cargo:check" && elapsed >= demote_after"#,
            ),
            0,
        )
        .expect("fast_lane.demoted query should compile");

        let ev = GateDomainEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            seq: 11,
            timestamp_ms: 12_000,
            payload: GateEventPayload::FastLaneDemoted {
                slot_id: 9,
                pid: 400,
                priority_class: PriorityClass::Normal,
                command: "cargo check".to_string(),
                key: "cargo:check".to_string(),
                elapsed_ms: 10_200,
                demote_after_ms: 10_000,
                active_heavy_slots: 2,
                heavy_slot_limit: 1,
                provenance: JobProvenance {
                    tool: Some("cargo".to_string()),
                    subcommand: Some("check".to_string()),
                    ..JobProvenance::default()
                },
            },
        };
        assert!(q.matches(&ev));
        let mut other_payload = ev.payload.clone();
        if let GateEventPayload::FastLaneDemoted { key, .. } = &mut other_payload {
            *key = "nix:eval".to_string();
        }
        let other = GateDomainEvent {
            payload: other_payload,
            ..ev
        };
        assert!(!q.matches(&other));
    }

    #[test]
    fn subscriber_cooldown_throttles_per_event_kind() {
        let mut cd = SubscriberCooldown::new(5_000);
        assert!(cd.allow("holder.stalled", 10_000));
        assert!(!cd.allow("holder.stalled", 12_000));
        // Distinct event kind is never suppressed by another kind's cooldown.
        assert!(cd.allow("pressure.changed", 12_000));
        assert!(cd.allow("holder.stalled", 15_000));
    }
}
