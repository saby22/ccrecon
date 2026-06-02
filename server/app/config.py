import os

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # ── Database (required — no defaults) ────────────────────────────────────
    DATABASE_URL: str
    DATABASE_SYNC_URL: str

    # ── DB connection pool ────────────────────────────────────────────────────
    # pool_size: persistent connections kept open
    # max_overflow: extra connections allowed beyond pool_size when busy
    # pool_timeout: seconds to wait for a free connection
    # pool_recycle: recycle connections older than N seconds (prevents stale TCP)
    # pool_pre_ping: sends SELECT 1 before using a connection (detects dropped)
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_POOL_TIMEOUT: int = 30
    DB_POOL_RECYCLE: int = 1800
    DB_POOL_PRE_PING: bool = True

    # ── LLM ──────────────────────────────────────────────────────────────────
    # LiteLLM provider keys — declared here so pydantic loads them from .env into os.environ via model_post_init
    # Supported: ANTHROPIC_API_KEY, GEMINI_API_KEY, OPENAI_API_KEY, OPENROUTER_API_KEY, GROQ_API_KEY
    GEMINI_API_KEY: str | None = None
    ANTHROPIC_API_KEY: str | None = None
    OPENAI_API_KEY: str | None = None
    OPENROUTER_API_KEY: str | None = None
    GROQ_API_KEY: str | None = None
    LLM_MODEL: str = "anthropic/claude-haiku-4-5-20251001"
    LLM_MODEL_STATEMENT: str | None = None
    LLM_FALLBACK_MODEL: str | None = None

    # ── Temporal ─────────────────────────────────────────────────────────────
    TEMPORAL_ADDRESS: str = "localhost:7233"
    TEMPORAL_NAMESPACE: str = "default"
    TEMPORAL_TASK_QUEUE: str = "cc-recon"
    TEMPORAL_TASK_QUEUES: str = "cc-recon"  # comma-separated for multi-queue workers

    # ── Kafka ─────────────────────────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC: str = "ccrecon.public.processing_inbox"
    KAFKA_TOPIC_TRANSACTIONS: str = "ccrecon.public.transactions"
    KAFKA_GROUP_ID: str = "ccrecon-workflow-starter"
    KAFKA_SCHEMA_REGISTRY_URL: str = "http://localhost:8081"
    # Handler failures: retry this many times (exponential backoff) before DLQ
    KAFKA_DLQ_MAX_RETRIES: int = 3

    # ── API security (required in production) ─────────────────────────────────
    WEBHOOK_SECRET: str  # required — no default

    # ── Observability ─────────────────────────────────────────────────────────
    OTEL_EXPORTER_OTLP_ENDPOINT: str = ""
    OTEL_SERVICE_NAME: str = "ccrecon"

    # ── App ───────────────────────────────────────────────────────────────────
    LOG_LEVEL: str = "INFO"
    ENVIRONMENT: str = "development"

    def model_post_init(self, __context) -> None:
        # Inject provider keys into os.environ so LiteLLM can read them
        _keys = {
            "GEMINI_API_KEY": self.GEMINI_API_KEY,
            "ANTHROPIC_API_KEY": self.ANTHROPIC_API_KEY,
            "OPENAI_API_KEY": self.OPENAI_API_KEY,
            "OPENROUTER_API_KEY": self.OPENROUTER_API_KEY,
            "GROQ_API_KEY": self.GROQ_API_KEY,
        }
        for k, v in _keys.items():
            if v:
                os.environ[k] = v


settings = Settings()
