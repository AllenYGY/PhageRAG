"""Runtime configuration loaded from environment variables."""

from __future__ import annotations

from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LGP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    dataset_id: str = "lightrag-biomedical"
    neo4j_uri: str = "bolt://127.0.0.1:7687"
    neo4j_database: str = "neo4j"
    neo4j_user: str = "neo4j"
    neo4j_password: SecretStr = SecretStr("")
    admin_token: SecretStr = SecretStr("")
    read_token: SecretStr = SecretStr("")
    ledger_path: Path = Path("var/lightrag-ledger.duckdb")
    analytics_root: Path = Path("var/analytics")
    hierarchy_bundle: Path | None = None
    community_reports_path: Path | None = None
    community_reports_frozen_dir: Path | None = None
    community_reports_hierarchy_dir: Path | None = None
    document_assets_dir: Path | None = None
    frontend_dist: Path = Path("frontend/dist")
    healthcheck_base_url: str = "http://127.0.0.1:9680"
    healthcheck_liveness_path: str = "/health"
    healthcheck_readiness_enabled: bool = False
    healthcheck_readiness_path: str = "/ready"
    healthcheck_timeout_seconds: float = Field(default=3.0, gt=0.0, le=30.0)
    query_timeout_seconds: float = 30.0
    request_timeout_seconds: float = 45.0
    rate_limit_per_minute: int = 240
    search_limit: int = 20
    neighbor_limit: int = 30
    local_node_limit: int = 500
    local_edge_limit: int = 1_500
    semantic_search_enabled: bool = False
    embedding_endpoint: str = ""
    embedding_model: str = "text-embedding-v4"
    embedding_dimension: int = Field(default=1024, ge=1)
    embedding_api_key: SecretStr = SecretStr("")
    embedding_send_dimension: bool = False
    embedding_timeout_seconds: float = Field(default=12.0, gt=0.0, le=60.0)
    embedding_index_name: str = Field(
        default="entity_embeddings",
        pattern=r"^[A-Za-z][A-Za-z0-9_]*$",
    )
    embedding_search_top_k: int = Field(default=100, ge=1, le=500)
    rag_gateway_url: str = ""
    rag_gateway_api_key: SecretStr = SecretStr("")
    rag_gateway_timeout_seconds: float = Field(default=120.0, gt=0.0, le=600.0)
    rag_gateway_health_timeout_seconds: float = Field(default=10.0, gt=0.0, le=60.0)

