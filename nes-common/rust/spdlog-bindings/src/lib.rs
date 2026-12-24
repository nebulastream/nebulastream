/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/
use cxx::SharedPtr;
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::OnceLock;
use tracing::span::Attributes;
use tracing::warn;
use tracing::{Event, Id, Subscriber};
use tracing_subscriber::filter::{FilterExt, LevelFilter, Targets, filter_fn};
use tracing_subscriber::layer::{Context, Filter};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry, reload};

#[cxx::bridge]
mod ffi {
    enum Level {
        Trace,
        Debug,
        Info,
        Warn,
        Error,
        Fatal,
    }

    extern "Rust" {
        fn initialize_logging(logger: SharedPtr<SpdLogger>, compiled_level: u8);
        fn change_log_level(spdlog_level: u8);
    }

    // C++ functions we'll call from Rust
    unsafe extern "C++" {
        include!("LoggerBindings.hpp");
        type SpdLogger;
        fn log(
            log: &SharedPtr<SpdLogger>,
            level: Level,
            file: &str,
            line_number: u32,
            message: &str,
        );
        fn mdc_insert(key: &str, message: &str);
        fn mdc_remove(key: &str);
    }
}
unsafe impl Send for ffi::SpdLogger {}
unsafe impl Sync for ffi::SpdLogger {}
pub struct SpdlogLayer {
    logger: SharedPtr<ffi::SpdLogger>,
}

impl SpdlogLayer {
    pub fn new(logger: SharedPtr<ffi::SpdLogger>) -> Self {
        SpdlogLayer { logger }
    }

    /// convert from `tracing` log-level to the cxx-bridge enum type
    fn convert_level(level: &tracing::Level) -> ffi::Level {
        match *level {
            tracing::Level::TRACE => ffi::Level::Trace,
            tracing::Level::DEBUG => ffi::Level::Debug,
            tracing::Level::INFO => ffi::Level::Info,
            tracing::Level::WARN => ffi::Level::Warn,
            tracing::Level::ERROR => ffi::Level::Error,
        }
    }
}

/// Renders an event as its message followed by each other field as ` name=value`.
/// E.g., `info!(from = %"Started", to = 3, "transition")` renders as `transition from=Started to=3`.
/// An event without a message renders only its fields, e.g. `key=7`.
#[derive(Default)]
struct MessageExtractor {
    message: String,
    fields: String,
}

impl MessageExtractor {
    fn render(event: &Event<'_>) -> String {
        let mut visitor = Self::default();
        event.record(&mut visitor);
        if visitor.message.is_empty() {
            return visitor.fields.trim_start().to_owned();
        }
        visitor.message + &visitor.fields
    }
}

impl tracing::field::Visit for MessageExtractor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            value.clone_into(&mut self.message);
        } else {
            write!(self.fields, " {}={value}", field.name()).unwrap();
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            write!(self.message, "{value:?}").unwrap();
        } else {
            write!(self.fields, " {}={value:?}", field.name()).unwrap();
        }
    }
}

struct PopulateSpanExtension<'a>(&'a mut HashMap<&'static str, String>);
impl tracing::field::Visit for PopulateSpanExtension<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name(), value.to_string());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name(), format!("{:?}", value).to_string());
    }
}

impl<S> Layer<S> for SpdlogLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    // Sync tracings span with spdlogs mdc
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        {
            let mut values = HashMap::new();
            let mut visitor = PopulateSpanExtension(&mut values);
            attrs.record(&mut visitor);
            span.extensions_mut().insert(values);
        }
    }

    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let message = MessageExtractor::render(event);

        // Extract metadata
        let metadata = event.metadata();
        let file = metadata.file().unwrap_or("");
        let line = metadata.line().unwrap_or(0);
        let level = Self::convert_level(metadata.level());

        ffi::log(&self.logger, level, file, line, message.as_str());
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            // Walk up the span hierarchy and insert all parent span fields
            let mut spans_to_insert = Vec::new();

            // Collect all spans from current to root
            let mut current = Some(span);
            while let Some(span_ref) = current {
                if let Some(fields) = span_ref.extensions().get::<HashMap<&'static str, String>>() {
                    spans_to_insert.push(fields.clone());
                }
                current = span_ref.parent();
            }

            // Insert in reverse order (root to current) so that child values override parent values
            for fields in spans_to_insert.iter().rev() {
                for (k, v) in fields {
                    ffi::mdc_insert(k, v);
                }
            }
        }
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        // TODO: There is actually a problem here. If a span entering a span overwrites a key, the key will be removed from the parent span.
        //       However the fix would have a grater performance impact, and its currently not worth it, as there are no duplicate keys.
        if let Some(span) = ctx.span(id) {
            if let Some(fields) = span.extensions().get::<HashMap<&'static str, String>>() {
                for k in fields.keys() {
                    ffi::mdc_remove(k);
                }
            }
        }
    }
}

/// Only these crates log below warn, so the debug and trace logs of dependencies do not clutter the NES logs.
/// A list of the dependencies to limit would miss each new dependency that logs.
const NES_CRATES: [&str; 14] = [
    "controller",
    "coordinator_bridge",
    "http_api",
    "migration",
    "model",
    "nebucli",
    "nes_client",
    "nes_network",
    "nes_network_bindings",
    "nes_rust_timestamp",
    "request_handler",
    "server",
    "simulation",
    "spdlog_bindings",
];

/// spdlog's runtime level, which the C++ logger updates whenever its level changes.
static RUNTIME_LEVEL: OnceLock<reload::Handle<LevelFilter, Registry>> = OnceLock::new();

/// `spdlog_level` is a value of spdlog's `level::level_enum` (`spdlog/common.h`), e.g. `0` for trace, `2` for info, `6` for off.
fn level_filter(spdlog_level: u8) -> LevelFilter {
    match spdlog_level {
        0 => LevelFilter::TRACE,
        1 => LevelFilter::DEBUG,
        2 => LevelFilter::INFO,
        3 => LevelFilter::WARN,
        // tracing has no level above error, so spdlog's critical becomes error.
        4 | 5 => LevelFilter::ERROR,
        _ => LevelFilter::OFF,
    }
}

fn targets(compiled_level: u8) -> Targets {
    let level = level_filter(compiled_level);
    Targets::new()
        .with_default(level.min(LevelFilter::WARN))
        .with_targets(NES_CRATES.map(|target| (target, level)))
}

/// Events below the runtime level are dropped here, before they are formatted.
/// Spans are filtered only by the compile-time level,
/// so a warning still shows the fields of the info spans around it when the runtime level is warn.
/// tracing stores for each log statement whether it is enabled, and a reload recomputes that,
/// so a level change also applies to the statements that already ran.
fn filter(compiled_level: u8) -> (impl Filter<Registry>, reload::Handle<LevelFilter, Registry>) {
    // The runtime level starts at trace, so that only the compile-time level applies until the first update.
    let (runtime_level, handle) = reload::Layer::new(LevelFilter::TRACE);
    let spans = filter_fn(|metadata| metadata.is_span());
    (targets(compiled_level).and(runtime_level.or(spans)), handle)
}

fn initialize_logging(logger: SharedPtr<ffi::SpdLogger>, compiled_level: u8) {
    // We want to propagate rust panics to terminate the application.
    std::panic::set_hook(Box::new(|panic_info| {
        eprintln!("panic: {panic_info}");
        std::process::exit(1);
    }));

    // Create spdlog layer
    let spdlog_layer = SpdlogLayer::new(logger);

    // Set the subscriber globally without calling init()
    let (log_filter, runtime_level) = filter(compiled_level);
    let subscriber = tracing_subscriber::registry().with(spdlog_layer.with_filter(log_filter));
    match tracing::subscriber::set_global_default(subscriber) {
        Ok(()) => {
            let _ = RUNTIME_LEVEL.set(runtime_level);
        }
        Err(e) => warn!("Could not initialize rust logger: {e:?}"),
    }
}

fn change_log_level(spdlog_level: u8) {
    if let Some(runtime_level) = RUNTIME_LEVEL.get() {
        if let Err(e) = runtime_level.reload(level_filter(spdlog_level)) {
            warn!("Could not change the rust log level: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use tracing::Level;

    struct Capture(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            self.0.lock().unwrap().push(MessageExtractor::render(event));
        }
    }

    #[test]
    fn event_fields_appended_to_message() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Capture(lines.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(from = %"Started", to = 3, name = "w", "transition");
            tracing::info!("plain {}", 1);
            tracing::info!(key = 7);
        });
        assert_eq!(
            *lines.lock().unwrap(),
            ["transition from=Started to=3 name=w", "plain 1", "key=7"]
        );
    }

    const TRACE: u8 = 0;
    const WARN: u8 = 3;
    const ERROR: u8 = 4;

    #[test]
    fn dependencies_log_only_warnings_and_errors() {
        let filter = targets(TRACE);
        assert!(filter.would_enable("request_handler::handler", &Level::TRACE));
        assert!(!filter.would_enable("sqlx::query", &Level::INFO));
        assert!(filter.would_enable("sqlx::query", &Level::WARN));
        assert!(!filter.would_enable("sea_orm::database::transaction", &Level::TRACE));
        assert!(!targets(ERROR).would_enable("sqlx::query", &Level::WARN));
    }

    /// A crate that is missing from the list logs only warnings and errors.
    #[test]
    fn nes_crates_match_the_workspace_members() {
        let manifest = |dir: &Path| std::fs::read_to_string(dir.join("Cargo.toml")).unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .find(|dir| dir.join("Cargo.toml").is_file() && manifest(dir).contains("[workspace]"))
            .unwrap();
        let root_manifest = manifest(root);
        let members = root_manifest
            .split_once("\nmembers = [")
            .unwrap()
            .1
            .split_once(']')
            .unwrap()
            .0;
        let mut crates: Vec<String> = members
            .split(',')
            .map(|member| member.trim().trim_matches('"'))
            .filter(|member| !member.is_empty())
            .map(|member| {
                let package = manifest(&root.join(member));
                let name = package
                    .lines()
                    .find_map(|line| line.strip_prefix("name = "))
                    .unwrap();
                name.trim_matches('"').replace('-', "_")
            })
            .collect();
        crates.sort();
        assert_eq!(crates, NES_CRATES);
    }

    fn log_info() {
        tracing::info!("info");
    }

    #[test]
    fn runtime_level_drops_events_but_not_spans() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (log_filter, runtime_level) = filter(TRACE);
        let subscriber =
            tracing_subscriber::registry().with(Capture(lines.clone()).with_filter(log_filter));
        tracing::subscriber::with_default(subscriber, || {
            runtime_level.reload(level_filter(WARN)).unwrap();
            let span = tracing::info_span!("context");
            log_info();
            runtime_level.reload(level_filter(TRACE)).unwrap();
            log_info();
            runtime_level.reload(level_filter(ERROR)).unwrap();
            log_info();
            assert!(!span.is_disabled());
        });
        assert_eq!(*lines.lock().unwrap(), ["info"]);
    }
}
