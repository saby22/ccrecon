from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    DATABASE_URL: str = "postgresql+asyncpg://ccrecon:localdev@localhost:5432/ccrecon"
    DATABASE_SYNC_URL: str = "postgresql://ccrecon:localdev@localhost:5432/ccrecon"

    LLM_MODEL: str = "anthropic/claude-haiku-4-5-20251001"
    LLM_MODEL_STATEMENT: str | None = None
    LLM_FALLBACK_MODEL: str | None = None
    ANTHROPIC_API_KEY: str = ""

    TEMPORAL_ADDRESS: str = "localhost:7233"
    TEMPORAL_TASK_QUEUE: str = "cc-recon"

    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC_INBOX: str = "ccrecon.public.processing_inbox"
    KAFKA_GROUP_ID: str = "ccrecon-workflow-starter"

    WEBHOOK_SECRET: str = "local-dev-secret"

    OTEL_EXPORTER_OTLP_ENDPOINT: str = ""
    OTEL_SERVICE_NAME: str = "ccrecon"

    LOG_LEVEL: str = "INFO"
    ENVIRONMENT: str = "development"


settings = Settings()
