from prometheus_client import Counter, Gauge, Histogram

# ── Ingestion ──
sms_received_total = Counter(
    "ccrecon_sms_received_total", "Raw SMS saved to inbox",
    ["status"],
)
email_alerts_received_total = Counter(
    "ccrecon_email_alerts_received_total", "Email alerts ingested",
    ["status"],
)
keyword_filter_total = Counter(
    "ccrecon_keyword_filter_total", "Keyword filter results",
    ["result"],
)

# ── LLM ──
llm_api_calls_total = Counter(
    "ccrecon_llm_api_calls_total", "LLM API calls",
    ["operation", "status"],
)
llm_api_duration_seconds = Histogram(
    "ccrecon_llm_api_duration_seconds", "LLM call duration",
    ["operation"],
    buckets=[0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0],
)
llm_tokens_total = Counter(
    "ccrecon_llm_tokens_total", "Tokens consumed",
    ["direction"],
)

# ── Transactions ──
transactions_created_total = Counter(
    "ccrecon_transactions_created_total", "Transactions created",
    ["source", "transaction_type"],
)
transactions_deduplicated_total = Counter(
    "ccrecon_transactions_deduplicated_total", "Duplicate transactions skipped",
    ["source"],
)

# ── Reconciliation ──
reconciliation_runs_total = Counter(
    "ccrecon_reconciliation_runs_total", "Reconciliation runs",
    ["trigger"],
)
reconciliation_matches_total = Counter(
    "ccrecon_reconciliation_matches_total", "Matches by pass",
    ["pass_name"],
)
reconciliation_duration_seconds = Histogram(
    "ccrecon_reconciliation_duration_seconds", "Full reconciliation duration",
    buckets=[0.5, 1, 2, 5, 10, 30],
)

# ── Ownership ──
ownership_auto_assigned_total = Counter(
    "ccrecon_ownership_auto_total", "Auto-assigned by rule",
    ["method"],
)
ownership_manual_labeled_total = Counter(
    "ccrecon_ownership_manual_total", "Manual labels",
)
ownership_rule_coverage = Gauge(
    "ccrecon_ownership_rule_coverage_ratio", "Fraction of txns auto-labeled",
    ["card_last4"],
)

# ── Review ──
transactions_needing_review = Gauge(
    "ccrecon_txns_needing_review", "Txns needing review",
    ["card_last4"],
)

# ── Summary ──
summary_computations_total = Counter(
    "ccrecon_summary_computations_total", "Summary computations",
    ["trigger"],
)
months_closed_total = Counter("ccrecon_months_closed_total", "Months closed")
months_reopened_total = Counter("ccrecon_months_reopened_total", "Months reopened")

# ── Merchant ──
merchant_cache_hits_total = Counter("ccrecon_merchant_cache_hits", "Alias cache hits")
merchant_cache_misses_total = Counter("ccrecon_merchant_cache_misses", "Alias cache misses")

# ── Kafka / CDC ──
kafka_events_consumed_total = Counter(
    "ccrecon_kafka_events_consumed_total", "CDC events consumed",
    ["table", "operation"],
)
kafka_consumer_lag = Gauge("ccrecon_kafka_consumer_lag", "Consumer lag (messages behind)")
kafka_event_processing_duration = Histogram(
    "ccrecon_kafka_event_processing_seconds", "Event to workflow start duration",
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0],
)
