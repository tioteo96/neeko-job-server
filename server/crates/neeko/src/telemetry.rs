//! Logging and tracing (`docs/SPEC.md` §13): structured events through `tracing`,
//! written to stderr so command output on stdout stays clean for pipes.
//!
//! `LOG_FORMAT=json` writes one JSON object per line with a stable set of top-level
//! fields: `timestamp`, `level`, `target`, `message`, the event's own fields, and —
//! for anything logged while an HTTP request is handled — `span` with `request_id`,
//! `method` and `route`.
//!
//! Built with the `otel` feature, the same spans are also exported over OTLP/HTTP
//! when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Without the feature none of that code
//! or its dependencies is in the binary.

use anyhow::Context;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::settings::LogFormat;

/// Keeps telemetry alive; dropping it flushes what is buffered.
pub struct Telemetry {
    #[cfg(feature = "otel")]
    tracer_provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
}

/// Install the global subscriber.
pub fn init(format: LogFormat, level: &str) -> anyhow::Result<Telemetry> {
    let filter =
        EnvFilter::try_new(level).with_context(|| format!("invalid LOG_LEVEL {level:?}"))?;
    let logs = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let logs = match format {
        LogFormat::Json => logs
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_span_list(false)
            .boxed(),
        LogFormat::Pretty => logs.pretty().boxed(),
    };
    let registry = tracing_subscriber::registry().with(filter).with(logs);

    #[cfg(feature = "otel")]
    {
        let tracer_provider = otel::tracer_provider()?;
        let layer = tracer_provider.as_ref().map(|provider| {
            use opentelemetry::trace::TracerProvider as _;
            tracing_opentelemetry::layer().with_tracer(provider.tracer("neeko"))
        });
        registry.with(layer).init();
        Ok(Telemetry { tracer_provider })
    }
    #[cfg(not(feature = "otel"))]
    {
        registry.init();
        Ok(Telemetry {})
    }
}

#[cfg(feature = "otel")]
impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(provider) = &self.tracer_provider {
            // Send what is still buffered; nothing useful can be done on failure.
            let _ = provider.shutdown();
        }
    }
}

#[cfg(feature = "otel")]
mod otel {
    use anyhow::Context;
    use opentelemetry_otlp::{Protocol, WithExportConfig};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use opentelemetry_sdk::Resource;

    /// A tracer provider exporting to `OTEL_EXPORTER_OTLP_ENDPOINT`, or `None` when
    /// that variable is not set (then nothing is exported). The exporter reads the
    /// standard `OTEL_EXPORTER_OTLP_*` variables itself; `OTEL_SERVICE_NAME`
    /// overrides the service name `neeko`.
    pub fn tracer_provider() -> anyhow::Result<Option<SdkTracerProvider>> {
        if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none_or(|v| v.is_empty()) {
            return Ok(None);
        }
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .build()
            .context("building the OTLP exporter from OTEL_EXPORTER_OTLP_*")?;
        let service = std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "neeko".to_owned());
        Ok(Some(
            SdkTracerProvider::builder()
                .with_batch_exporter(exporter)
                .with_resource(Resource::builder().with_service_name(service).build())
                .build(),
        ))
    }
}
