use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use sqlx::PgPool;
use teloxide::RequestError;

use crate::bot::commands::BotCommand;
use crate::error::AppError;

const QUOTE_BOUNDS: [u64; 10] = [25, 50, 100, 150, 250, 400, 600, 1000, 2000, 5000];
const COMMAND_BOUNDS: [u64; 12] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000];
const DB_BOUNDS: [u64; 11] = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000];
const ERROR_KINDS: [&str; 6] = ["database", "telegram", "http", "render", "config", "other"];

macro_rules! labels {
    ($name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug)]
        #[repr(usize)]
        pub enum $name { $($variant),+ }
        impl $name {
            const LABELS: &'static [&'static str] = &[$($label),+];
        }
    };
}
labels!(UpdateKind { Message => "message", EditedMessage => "edited_message", MessageReaction => "message_reaction", MyChatMember => "my_chat_member", CallbackQuery => "callback_query" });
labels!(HandlerKind { Message => "message", EditedMessage => "edited_message", MessageReaction => "message_reaction", MyChatMember => "my_chat_member", CallbackQuery => "callback_query", OffloadedCommand => "offloaded_command", DmBatch => "dm_batch" });
labels!(TwemojiOutcome { RamHit => "ram_hit", DiskHit => "disk_hit", NetworkOk => "network_ok", NotFound => "not_found", Error => "error", OfflineSkip => "offline_skip" });
labels!(AnekdotOutcome { Ok => "ok", Empty => "empty", Error => "error" });
labels!(StickerPackOp { Create => "create", Add => "add", Delete => "delete", Reorder => "reorder", Rename => "rename", Link => "link", Import => "import" });
labels!(StickerPackOutcome { Ok => "ok", PackFull => "pack_full", NeedsStart => "needs_start", Error => "error" });

#[derive(Default)]
pub struct RuntimeSnapshot {
    pub in_flight_tasks: usize,
    pub dm_batches_pending: usize,
    pub active_nofuck_participants: usize,
    pub known_chats: usize,
    pub known_users: usize,
    pub rep_triggers: usize,
    pub chat_cooldowns: usize,
    pub rating_enabled: usize,
    pub gif_enabled: usize,
    pub toxic_holders: usize,
    pub chat_ranks: usize,
    pub anek_searches: usize,
    pub llm_cooldowns: usize,
    pub command_user_cooldowns: usize,
    pub command_global_cooldowns: usize,
    pub pending_pack_creations: usize,
    pub pending_pack_imports: usize,
    pub ram_images: usize,
    pub ram_image_cache_bytes: u64,
}

struct FixedHistogram<const N: usize> {
    buckets: [AtomicU64; N],
    overflow: AtomicU64,
    sum: AtomicU64,
}
impl<const N: usize> Default for FixedHistogram<N> {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            overflow: AtomicU64::new(0),
            sum: AtomicU64::new(0),
        }
    }
}
impl<const N: usize> FixedHistogram<N> {
    fn record(&self, bounds: &[u64; N], value: u64) {
        let index = bounds.partition_point(|&bound| bound < value);
        self.buckets
            .get(index)
            .unwrap_or(&self.overflow)
            .fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(value, Ordering::Relaxed);
    }
    fn render(&self, output: &mut String, name: &str, bounds: &[u64; N]) {
        writeln!(output, "# TYPE {name} histogram").unwrap();
        let mut count = 0;
        for (bound, bucket) in bounds.iter().zip(&self.buckets) {
            count += bucket.load(Ordering::Relaxed);
            writeln!(output, "{name}_bucket{{le=\"{bound}\"}} {count}").unwrap();
        }
        count += self.overflow.load(Ordering::Relaxed);
        writeln!(
            output,
            "{name}_bucket{{le=\"+Inf\"}} {count}\n{name}_sum {}\n{name}_count {count}",
            self.sum.load(Ordering::Relaxed)
        )
        .unwrap();
    }
}

pub struct Metrics {
    pub updates_total: AtomicU64,
    pub commands_total: AtomicU64,
    pub messages_archived_total: AtomicU64,
    pub rep_changes_total: AtomicU64,
    pub toxic_events_total: AtomicU64,
    pub nofuck_violations_total: AtomicU64,
    pub quotes_rendered_total: AtomicU64,
    pub quotes_failed_total: AtomicU64,
    pub telegram_api_errors_total: AtomicU64,
    pub telegram_api_429_total: AtomicU64,
    pub telegram_api_network_errors_total: AtomicU64,
    pub llm_requests_total: AtomicU64,
    pub llm_errors_total: AtomicU64,
    ready: AtomicBool,
    started: Instant,
    runtime_probe: OnceLock<Arc<dyn Fn() -> RuntimeSnapshot + Send + Sync>>,
    quote_duration: FixedHistogram<10>,
    command_duration: FixedHistogram<12>,
    db_duration: FixedHistogram<11>,
    updates: [AtomicU64; UpdateKind::LABELS.len()],
    commands: [AtomicU64; BotCommand::ALL.len()],
    handler_errors: [[AtomicU64; ERROR_KINDS.len()]; HandlerKind::LABELS.len()],
    twemoji: [AtomicU64; 6],
    anekdot: [AtomicU64; 3],
    sticker_ops: [[AtomicU64; 4]; 7],
    otel_dropped: AtomicU64,
    otel_errors: AtomicU64,
}
impl Default for Metrics {
    fn default() -> Self {
        Self {
            updates_total: AtomicU64::new(0),
            commands_total: AtomicU64::new(0),
            messages_archived_total: AtomicU64::new(0),
            rep_changes_total: AtomicU64::new(0),
            toxic_events_total: AtomicU64::new(0),
            nofuck_violations_total: AtomicU64::new(0),
            quotes_rendered_total: AtomicU64::new(0),
            quotes_failed_total: AtomicU64::new(0),
            telegram_api_errors_total: AtomicU64::new(0),
            telegram_api_429_total: AtomicU64::new(0),
            telegram_api_network_errors_total: AtomicU64::new(0),
            llm_requests_total: AtomicU64::new(0),
            llm_errors_total: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            started: Instant::now(),
            runtime_probe: OnceLock::new(),
            quote_duration: FixedHistogram::default(),
            command_duration: FixedHistogram::default(),
            db_duration: FixedHistogram::default(),
            updates: std::array::from_fn(|_| AtomicU64::new(0)),
            commands: std::array::from_fn(|_| AtomicU64::new(0)),
            handler_errors: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            twemoji: std::array::from_fn(|_| AtomicU64::new(0)),
            anekdot: std::array::from_fn(|_| AtomicU64::new(0)),
            sticker_ops: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            otel_dropped: AtomicU64::new(0),
            otel_errors: AtomicU64::new(0),
        }
    }
}
impl Metrics {
    pub fn record_update(&self, kind: UpdateKind) -> u64 {
        self.updates[kind as usize].fetch_add(1, Ordering::Relaxed);
        self.updates_total.fetch_add(1, Ordering::Relaxed)
    }
    pub fn record_command(&self, command: &BotCommand) {
        self.commands[*command as usize].fetch_add(1, Ordering::Relaxed);
        self.commands_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_handler_error(&self, handler: HandlerKind, error: &AppError) {
        let kind = ERROR_KINDS
            .iter()
            .position(|&s| s == error.kind_str())
            .expect("known error kind");
        self.handler_errors[handler as usize][kind].fetch_add(1, Ordering::Relaxed);
        self.record_app_error(error);
    }
    pub fn record_twemoji_fetch(&self, outcome: TwemojiOutcome) {
        self.twemoji[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_anekdot_fetch(&self, outcome: AnekdotOutcome) {
        self.anekdot[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_sticker_pack_op(&self, op: StickerPackOp, outcome: StickerPackOutcome) {
        self.sticker_ops[op as usize][outcome as usize].fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_otel_spans_dropped(&self, count: u64) {
        self.otel_dropped.fetch_add(count, Ordering::Relaxed);
    }
    pub fn record_otel_export_error(&self) {
        self.otel_errors.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_command_duration_ms(&self, ms: u64) {
        self.command_duration.record(&COMMAND_BOUNDS, ms);
    }
    pub fn record_db_ingest_duration_ms(&self, ms: u64) {
        self.db_duration.record(&DB_BOUNDS, ms);
    }
    pub fn record_quote_render_ms(&self, ms: u64) {
        self.quote_duration.record(&QUOTE_BOUNDS, ms);
        self.quotes_rendered_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_quote_render_failure(&self) {
        self.quotes_failed_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_telegram_error(&self, err: &RequestError) {
        self.telegram_api_errors_total
            .fetch_add(1, Ordering::Relaxed);
        match err {
            RequestError::RetryAfter(_) => &self.telegram_api_429_total,
            RequestError::Network(_) => &self.telegram_api_network_errors_total,
            _ => return,
        }
        .fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_app_error(&self, err: &AppError) {
        if let AppError::Telegram(err) = err {
            self.record_telegram_error(err);
        }
    }
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Relaxed);
    }
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }
    pub fn set_runtime_probe(&self, probe: Arc<dyn Fn() -> RuntimeSnapshot + Send + Sync>) {
        let _ = self.runtime_probe.set(probe);
    }
    pub fn render_prometheus(&self, pool: &PgPool) -> String {
        let pool_size = pool.size();
        let pool_idle = pool.num_idle();
        let mut output = format!(
            concat!(
                "# TYPE slovobot_updates_total counter\n",
                "slovobot_updates_total {}\n",
                "# TYPE slovobot_commands_total counter\n",
                "slovobot_commands_total {}\n",
                "# TYPE slovobot_messages_archived_total counter\n",
                "slovobot_messages_archived_total {}\n",
                "# TYPE slovobot_rep_changes_total counter\n",
                "slovobot_rep_changes_total {}\n",
                "# TYPE slovobot_toxic_events_total counter\n",
                "slovobot_toxic_events_total {}\n",
                "# TYPE slovobot_nofuck_violations_total counter\n",
                "slovobot_nofuck_violations_total {}\n",
                "# TYPE slovobot_quotes_rendered_total counter\n",
                "slovobot_quotes_rendered_total {}\n",
                "# TYPE slovobot_quotes_failed_total counter\n",
                "slovobot_quotes_failed_total {}\n",
                "# TYPE slovobot_telegram_api_errors_total counter\n",
                "slovobot_telegram_api_errors_total {}\n",
                "# TYPE slovobot_telegram_api_429_total counter\n",
                "slovobot_telegram_api_429_total {}\n",
                "# TYPE slovobot_telegram_api_network_errors_total counter\n",
                "slovobot_telegram_api_network_errors_total {}\n",
                "# TYPE slovobot_ready gauge\n",
                "slovobot_ready {}\n",
                "# TYPE slovobot_llm_requests_total counter\n",
                "slovobot_llm_requests_total {}\n",
                "# TYPE slovobot_llm_errors_total counter\n",
                "slovobot_llm_errors_total {}\n",
                "# TYPE slovobot_db_pool_connections gauge\n",
                "slovobot_db_pool_connections {}\n",
                "# TYPE slovobot_db_pool_idle gauge\n",
                "slovobot_db_pool_idle {}\n",
            ),
            self.updates_total.load(Ordering::Relaxed),
            self.commands_total.load(Ordering::Relaxed),
            self.messages_archived_total.load(Ordering::Relaxed),
            self.rep_changes_total.load(Ordering::Relaxed),
            self.toxic_events_total.load(Ordering::Relaxed),
            self.nofuck_violations_total.load(Ordering::Relaxed),
            self.quotes_rendered_total.load(Ordering::Relaxed),
            self.quotes_failed_total.load(Ordering::Relaxed),
            self.telegram_api_errors_total.load(Ordering::Relaxed),
            self.telegram_api_429_total.load(Ordering::Relaxed),
            self.telegram_api_network_errors_total
                .load(Ordering::Relaxed),
            u8::from(self.is_ready()),
            self.llm_requests_total.load(Ordering::Relaxed),
            self.llm_errors_total.load(Ordering::Relaxed),
            pool_size,
            pool_idle,
        );
        self.quote_duration.render(
            &mut output,
            "slovobot_quote_render_duration_ms",
            &QUOTE_BOUNDS,
        );
        self.command_duration
            .render(&mut output, "slovobot_command_duration_ms", &COMMAND_BOUNDS);
        self.db_duration
            .render(&mut output, "slovobot_db_ingest_duration_ms", &DB_BOUNDS);
        for (name, value) in [
            ("slovobot_uptime_seconds", self.started.elapsed().as_secs()),
            (
                "slovobot_process_resident_memory_bytes",
                resident_memory_bytes(),
            ),
            (
                "slovobot_db_pool_acquired",
                (pool_size as usize).saturating_sub(pool_idle) as u64,
            ),
        ] {
            gauge(&mut output, name, value);
        }
        let snapshot = self
            .runtime_probe
            .get()
            .map(|probe| probe())
            .unwrap_or_default();
        for (name, value) in [
            ("slovobot_in_flight_tasks", snapshot.in_flight_tasks as u64),
            (
                "slovobot_dm_batches_pending",
                snapshot.dm_batches_pending as u64,
            ),
            (
                "slovobot_active_nofuck_participants",
                snapshot.active_nofuck_participants as u64,
            ),
            (
                "slovobot_ram_image_cache_bytes",
                snapshot.ram_image_cache_bytes,
            ),
        ] {
            gauge(&mut output, name, value);
        }
        output.push_str("# TYPE slovobot_cache_entries gauge\n");
        for (name, value) in [
            ("known_chats", snapshot.known_chats),
            ("known_users", snapshot.known_users),
            ("rep_triggers", snapshot.rep_triggers),
            ("chat_cooldowns", snapshot.chat_cooldowns),
            ("rating_enabled", snapshot.rating_enabled),
            ("gif_enabled", snapshot.gif_enabled),
            ("toxic_holders", snapshot.toxic_holders),
            ("chat_ranks", snapshot.chat_ranks),
            ("anek_searches", snapshot.anek_searches),
            ("llm_cooldowns", snapshot.llm_cooldowns),
            ("command_user_cooldowns", snapshot.command_user_cooldowns),
            (
                "command_global_cooldowns",
                snapshot.command_global_cooldowns,
            ),
            ("pending_pack_creations", snapshot.pending_pack_creations),
            ("pending_pack_imports", snapshot.pending_pack_imports),
            ("ram_images", snapshot.ram_images),
        ] {
            writeln!(output, "slovobot_cache_entries{{cache=\"{name}\"}} {value}").unwrap();
        }
        writeln!(
            output,
            "# TYPE slovobot_build_info gauge\nslovobot_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        )
        .unwrap();
        labelled(
            &mut output,
            "slovobot_updates_by_kind_total",
            "kind",
            UpdateKind::LABELS,
            &self.updates,
        );
        output.push_str("# TYPE slovobot_commands_by_name_total counter\n");
        for command in BotCommand::ALL {
            writeln!(
                output,
                "slovobot_commands_by_name_total{{command=\"{}\"}} {}",
                command.metric_name(),
                self.commands[command as usize].load(Ordering::Relaxed)
            )
            .unwrap();
        }
        output.push_str("# TYPE slovobot_handler_errors_total counter\n");
        for (handler, counts) in HandlerKind::LABELS.iter().zip(&self.handler_errors) {
            for (kind, count) in ERROR_KINDS.iter().zip(counts) {
                writeln!(
                    output,
                    "slovobot_handler_errors_total{{handler=\"{handler}\",kind=\"{kind}\"}} {}",
                    count.load(Ordering::Relaxed)
                )
                .unwrap();
            }
        }
        labelled(
            &mut output,
            "slovobot_twemoji_fetches_total",
            "outcome",
            TwemojiOutcome::LABELS,
            &self.twemoji,
        );
        labelled(
            &mut output,
            "slovobot_anekdot_fetches_total",
            "outcome",
            AnekdotOutcome::LABELS,
            &self.anekdot,
        );
        output.push_str("# TYPE slovobot_sticker_pack_ops_total counter\n");
        for (op, counts) in StickerPackOp::LABELS.iter().zip(&self.sticker_ops) {
            for (outcome, count) in StickerPackOutcome::LABELS.iter().zip(counts) {
                writeln!(
                    output,
                    "slovobot_sticker_pack_ops_total{{op=\"{op}\",outcome=\"{outcome}\"}} {}",
                    count.load(Ordering::Relaxed)
                )
                .unwrap();
            }
        }
        for (name, count) in [
            ("slovobot_otel_spans_dropped_total", &self.otel_dropped),
            ("slovobot_otel_export_errors_total", &self.otel_errors),
        ] {
            writeln!(
                output,
                "# TYPE {name} counter\n{name} {}",
                count.load(Ordering::Relaxed)
            )
            .unwrap();
        }
        output
    }
}
fn gauge(output: &mut String, name: &str, value: u64) {
    writeln!(output, "# TYPE {name} gauge\n{name} {value}").unwrap();
}
fn labelled(output: &mut String, name: &str, label: &str, labels: &[&str], counts: &[AtomicU64]) {
    writeln!(output, "# TYPE {name} counter").unwrap();
    for (value, count) in labels.iter().zip(counts) {
        writeln!(
            output,
            "{name}{{{label}=\"{value}\"}} {}",
            count.load(Ordering::Relaxed)
        )
        .unwrap();
    }
}
#[cfg(target_os = "linux")]
fn resident_memory_bytes() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    static PAGE_SIZE: OnceLock<u64> = OnceLock::new();
    let page_size = *PAGE_SIZE.get_or_init(|| {
        let auxv = std::fs::read("/proc/self/auxv").unwrap_or_default();
        parse_auxv_page_size(&auxv)
    });
    parse_resident_memory(&statm, page_size)
}
#[cfg(any(target_os = "linux", test))]
fn parse_auxv_page_size(auxv: &[u8]) -> u64 {
    const ENTRY_SIZE: usize = 2 * std::mem::size_of::<usize>();
    auxv.as_chunks::<ENTRY_SIZE>()
        .0
        .iter()
        .find_map(|entry| {
            let (key, value) = entry.split_at(std::mem::size_of::<usize>());
            let key = usize::from_ne_bytes(key.try_into().ok()?);
            let value = usize::from_ne_bytes(value.try_into().ok()?);
            (key == 6 && value != 0).then_some(value as u64)
        })
        .unwrap_or(4096)
}
#[cfg(any(target_os = "linux", test))]
fn parse_resident_memory(statm: &str, page_size: u64) -> u64 {
    statm
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
        .saturating_mul(page_size)
}
#[cfg(not(target_os = "linux"))]
fn resident_memory_bytes() -> u64 {
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use teloxide::{RequestError, types::Seconds};

    #[tokio::test]
    async fn histograms_and_labelled_counters_are_rendered() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://unused@localhost/unused")
            .unwrap();
        let metrics = Metrics::default();
        metrics.record_quote_render_ms(26);
        metrics.record_quote_render_ms(5001);
        metrics.record_command_duration_ms(5);
        metrics.record_command_duration_ms(30001);
        metrics.record_db_ingest_duration_ms(2);
        metrics.record_db_ingest_duration_ms(5001);
        assert_eq!(metrics.record_update(UpdateKind::Message), 0);
        metrics.record_command(&BotCommand::ALL[0]);
        metrics.record_handler_error(
            HandlerKind::DmBatch,
            &AppError::Telegram(RequestError::RetryAfter(Seconds::from_seconds(1))),
        );
        metrics.record_twemoji_fetch(TwemojiOutcome::DiskHit);
        metrics.record_anekdot_fetch(AnekdotOutcome::Empty);
        metrics.record_sticker_pack_op(StickerPackOp::Import, StickerPackOutcome::NeedsStart);
        metrics.record_otel_spans_dropped(2);
        metrics.record_otel_export_error();
        metrics.set_runtime_probe(Arc::new(|| RuntimeSnapshot {
            in_flight_tasks: 3,
            known_chats: 4,
            ram_image_cache_bytes: 5,
            ..RuntimeSnapshot::default()
        }));
        metrics.set_runtime_probe(Arc::new(RuntimeSnapshot::default));
        let output = metrics.render_prometheus(&pool);
        for expected in [
            "slovobot_quote_render_duration_ms_bucket{le=\"25\"} 0",
            "slovobot_quote_render_duration_ms_bucket{le=\"50\"} 1",
            "slovobot_quote_render_duration_ms_bucket{le=\"+Inf\"} 2",
            "slovobot_quote_render_duration_ms_sum 5027",
            "slovobot_command_duration_ms_bucket{le=\"5\"} 1",
            "slovobot_command_duration_ms_bucket{le=\"+Inf\"} 2",
            "slovobot_db_ingest_duration_ms_bucket{le=\"1\"} 0",
            "slovobot_db_ingest_duration_ms_bucket{le=\"2\"} 1",
            "slovobot_db_ingest_duration_ms_bucket{le=\"+Inf\"} 2",
            "slovobot_updates_by_kind_total{kind=\"message\"} 1",
            "slovobot_handler_errors_total{handler=\"dm_batch\",kind=\"telegram\"} 1",
            "slovobot_telegram_api_429_total 1",
            "slovobot_twemoji_fetches_total{outcome=\"disk_hit\"} 1",
            "slovobot_anekdot_fetches_total{outcome=\"empty\"} 1",
            "slovobot_sticker_pack_ops_total{op=\"import\",outcome=\"needs_start\"} 1",
            "slovobot_otel_spans_dropped_total 2",
            "slovobot_otel_export_errors_total 1",
            "slovobot_in_flight_tasks 3",
            "slovobot_cache_entries{cache=\"known_chats\"} 4",
            "slovobot_ram_image_cache_bytes 5",
        ] {
            assert!(
                output.lines().any(|line| line == expected),
                "missing {expected}"
            );
        }
        assert!(output.contains(&format!(
            "slovobot_commands_by_name_total{{command=\"{}\"}} 1\n",
            BotCommand::ALL[0].metric_name()
        )));
    }

    #[test]
    fn statm_uses_resident_pages() {
        assert_eq!(parse_resident_memory("100 7 3", 4096), 28672);
        assert_eq!(parse_resident_memory("invalid", 4096), 0);

        let mut auxv = Vec::new();
        auxv.extend_from_slice(&1usize.to_ne_bytes());
        auxv.extend_from_slice(&999usize.to_ne_bytes());
        auxv.extend_from_slice(&6usize.to_ne_bytes());
        auxv.extend_from_slice(&16384usize.to_ne_bytes());
        assert_eq!(parse_auxv_page_size(&auxv), 16384);
        assert_eq!(parse_auxv_page_size(&[]), 4096);
    }
}
