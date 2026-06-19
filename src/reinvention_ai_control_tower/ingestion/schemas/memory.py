"""
Payload schemas for all memory module events.

Grouped by pipeline layer to mirror the EM sheet of
Module Event Emission to CT.xlsx.
"""
from __future__ import annotations

from typing import Any, Optional
from pydantic import field_validator

from .base import BasePayload, TokenUsagePayload


# ─────────────────────────────────────────────────────────────────────────────
# API Layer
# ─────────────────────────────────────────────────────────────────────────────

class MemoryApiRequestReceived(BasePayload):
    """memory.api.request.received"""
    http_method: str
    path: str
    product_caller: Optional[str] = None
    transaction_id: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None


class MemoryApiResponseSent(BasePayload):
    """memory.api.response.sent"""
    http_method: str
    path: str
    status_code: int
    duration_ms: int
    product_caller: Optional[str] = None
    transaction_id: Optional[str] = None
    description: Optional[str] = None
    severity: Optional[str] = None

    @field_validator("status_code", mode="before")
    @classmethod
    def valid_http_status(cls, v: int) -> int:
        if not (100 <= v <= 599):
            raise ValueError("status_code must be a valid HTTP status (100-599)")
        return v


class MemoryApiHealthCheck(BasePayload):
    """memory.api.health.check"""
    path: str
    description: Optional[str] = None
    severity: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────────
# Authentication & Authorization
# ─────────────────────────────────────────────────────────────────────────────

class MemoryAuthTokenValidated(BasePayload):
    """memory.auth.token.validated"""
    endpoint: str
    description: Optional[str] = None
    severity: Optional[str] = None


class MemoryAuthTokenFailed(BasePayload):
    """memory.auth.token.failed"""
    endpoint: str
    error_reason: str
    description: Optional[str] = None
    severity: Optional[str] = None


class MemoryTenantConfigValidated(BasePayload):
    """memory.tenant.config.validated"""
    classification_context: str
    language: str
    description: Optional[str] = None
    severity: Optional[str] = None


class MemoryTenantConfigNotFound(BasePayload):
    """memory.tenant.config.not_found"""
    classification_context: str
    language: str
    description: Optional[str] = None
    severity: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────────
# Ingestion
# ─────────────────────────────────────────────────────────────────────────────

class MemoryIngestionRequestReceived(BasePayload):
    """memory.ingestion.request.received"""
    classification_context: str
    language: str
    file_count: int
    transaction_id: Optional[str] = None
    product_caller: Optional[str] = None

    @field_validator("file_count", mode="before")
    @classmethod
    def positive_file_count(cls, v: int) -> int:
        if v < 1:
            raise ValueError("file_count must be >= 1")
        return v


class MemoryIngestionZipExtracted(BasePayload):
    """memory.ingestion.zip.extracted"""
    zip_filename: str
    extracted_file_count: int


class MemoryIngestionFileRejected(BasePayload):
    """memory.ingestion.file.rejected"""
    filename: str
    file_size_bytes: Optional[int] = None
    rejection_reason: str


class MemoryIngestionDuplicateDetected(BasePayload):
    """memory.ingestion.duplicate.detected"""
    filename: str
    existing_ingestion_id: str


class MemoryIngestionStatusPending(BasePayload):
    """memory.ingestion.status.pending"""
    ingestion_id: str
    filename: str
    file_size_bytes: int
    minio_path: str
    classification_context: str
    language: str


class MemoryIngestionMinioUploadCompleted(BasePayload):
    """memory.ingestion.minio.upload.completed"""
    ingestion_id: str
    minio_path: str
    file_size_bytes: int


class MemoryIngestionKafkaEventPublished(BasePayload):
    """memory.ingestion.kafka.event.published"""
    ingestion_id: str
    kafka_topic: str
    partition: int
    offset: int
    retry_count: int


class MemoryIngestionKafkaPublishFailed(BasePayload):
    """memory.ingestion.kafka.publish.failed"""
    ingestion_id: str
    kafka_topic: str
    error: str
    fallback_mode: Optional[str] = None


class MemoryIngestionKafkaEventConsumed(BasePayload):
    """memory.ingestion.kafka.event.consumed"""
    ingestion_id: str
    kafka_topic: str
    consumer_group: str
    retry_count: int


class MemoryIngestionDocumentParsingStarted(BasePayload):
    """memory.ingestion.document.parsing.started"""
    ingestion_id: str
    filename: str
    file_format: str


class MemoryIngestionDocumentParsingCompleted(BasePayload):
    """memory.ingestion.document.parsing.completed"""
    ingestion_id: str
    file_format: str
    page_count: int
    char_count: int


class MemoryIngestionDocumentParsingFailed(BasePayload):
    """memory.ingestion.document.parsing.failed"""
    ingestion_id: str
    filename: str
    file_format: str
    error: str


class MemoryIngestionChunkingCompleted(BasePayload):
    """memory.ingestion.chunking.completed"""
    ingestion_id: str
    chunking_strategy: str
    chunk_count: int


class MemoryIngestionEmbeddingCompleted(BasePayload):
    """memory.ingestion.embedding.completed"""
    ingestion_id: str
    chunk_count: int
    embedding_model: str
    latency_ms: int


class MemoryIngestionEmbeddingFailed(BasePayload):
    """memory.ingestion.embedding.failed"""
    ingestion_id: str
    embedding_model: str
    error: str


class MemoryIngestionTopicAssigned(BasePayload):
    """memory.ingestion.topic.assigned"""
    ingestion_id: str
    topic_model: str
    topic_count: int


class MemoryIngestionVersionMarked(BasePayload):
    """memory.ingestion.version.marked"""
    document_id: str
    previous_version: str
    new_version: str
    deprecated_chunk_count: int


class MemoryIngestionCompleted(BasePayload):
    """memory.ingestion.completed"""
    ingestion_id: str
    chunk_count: int
    total_latency_ms: int
    classification_context: str
    language: str


class MemoryIngestionFailed(BasePayload):
    """memory.ingestion.failed"""
    ingestion_id: str
    failed_step: str
    error: str
    retry_count: int


class MemoryIngestionDlqRouted(BasePayload):
    """memory.ingestion.dlq.routed"""
    ingestion_id: str
    retry_count: int
    max_retries: int
    dlq_topic: str
    last_error: str


class MemoryIngestionAmendmentDetected(BasePayload):
    """memory.ingestion.amendment.detected"""
    ingestion_id: str
    document_id: str
    new_version: int | str


class MemoryIngestionMappingJson(BasePayload):
    """memory.ingestion.mapping.json"""
    ingestion_id: str
    mapping: dict[str, Any]


class MemoryIngestionMappingLegacy(BasePayload):
    """memory.ingestion.mapping.legacy"""
    ingestion_id: str
    document_ids_csv: str


# ─────────────────────────────────────────────────────────────────────────────
# Retrieval
# ─────────────────────────────────────────────────────────────────────────────

class MemoryRetrievalRequestReceived(BasePayload):
    """memory.retrieval.request.received"""
    query_hash: str
    classification_context: str
    language: str
    retrieval_method: str
    top_k: int
    transaction_id: Optional[str] = None
    product_caller: Optional[str] = None


class MemoryRetrievalQueryNormalized(BasePayload):
    """memory.retrieval.query.normalized"""
    original_query_hash: str
    normalized_query_hash: str


class MemoryRetrievalSourceIdResolved(BasePayload):
    """memory.retrieval.source_id.resolved"""
    ingestion_ids: list[str]
    resolved_source_ids: list[str]


class MemoryRetrievalCollectionResolved(BasePayload):
    """memory.retrieval.collection.resolved"""
    collection_name: str
    project_id: Optional[str] = None
    scoped_to_project: bool


class MemoryRetrievalCacheHit(BasePayload):
    """memory.retrieval.cache.hit"""
    query_hash: str
    cache_latency_ms: int


class MemoryRetrievalCacheMiss(BasePayload):
    """memory.retrieval.cache.miss"""
    query_hash: str


class MemoryRetrievalVectorSearchExecuted(BasePayload):
    """memory.retrieval.vector_search.executed"""
    collection_name: str
    retrieval_method: str
    top_k: int
    result_count: int
    latency_ms: int


class MemoryRetrievalDeduplicationCompleted(BasePayload):
    """memory.retrieval.deduplication.completed"""
    input_chunk_count: int
    output_chunk_count: int
    removed_count: int


class MemoryRetrievalRerankingExecuted(BasePayload):
    """memory.retrieval.reranking.executed"""
    input_chunk_count: int
    output_chunk_count: int
    latency_ms: int


class MemoryRetrievalLlmSummaryGenerated(BasePayload):
    """memory.retrieval.llm_summary.generated"""
    chunk_count: int
    llm_model: str
    latency_ms: int


class MemoryRetrievalResultCached(BasePayload):
    """memory.retrieval.result.cached"""
    query_hash: str
    result_count: int
    ttl_seconds: Optional[int] = None
    cache_store_latency_ms: Optional[int] = None


class MemoryRetrievalCompleted(BasePayload):
    """memory.retrieval.completed"""
    query_hash: str
    result_count: int
    cache_used: bool
    total_latency_ms: int


class MemoryRetrievalFailed(BasePayload):
    """memory.retrieval.failed"""
    query_hash: str
    failed_step: str
    error: str


# ─────────────────────────────────────────────────────────────────────────────
# Project Management
# ─────────────────────────────────────────────────────────────────────────────

class MemoryProjectInitRequested(BasePayload):
    """memory.project.init.requested"""
    project_name: Optional[str] = None
    classification_context: str
    language: str


class MemoryProjectDuplicateDetected(BasePayload):
    """memory.project.duplicate.detected"""
    project_name: Optional[str] = None
    classification_context: str


class MemoryProjectMilvusCollectionCreated(BasePayload):
    """memory.project.milvus_collection.created"""
    collection_name: str
    project_id: str


class MemoryProjectMetadataPersisted(BasePayload):
    """memory.project.metadata.persisted"""
    project_id: str
    project_name: str
    collection_name: str


class MemoryProjectInitFailed(BasePayload):
    """memory.project.init.failed"""
    project_name: Optional[str] = None
    failed_step: Optional[str] = None
    error: str



# Generated by GitHub Copilot
class MemoryProjectMilvusCollectionDropped(BasePayload):
    """memory.project.milvus_collection.dropped"""
    collection_name: str
    rollback_reason: str

# Add any missing event types below as needed for full coverage

# Example: MemoryProjectDeleted, MemoryProjectRestored, etc.
# (Add new classes here if required by future event types)


# ─────────────────────────────────────────────────────────────────────────────
# Method One Retrieval
# ─────────────────────────────────────────────────────────────────────────────

class MemoryMethodOneRetrievalStarted(BasePayload):
    """memory.method_one.retrieval.started"""
    product_caller: Optional[str] = None
    transaction_id: Optional[str] = None
    candidate_count: Optional[int] = None


class MemoryMethodOneSaSelected(BasePayload):
    """memory.method_one.sa.selected"""
    product_caller: Optional[str] = None
    transaction_id: Optional[str] = None
    selected_sa_ids: Optional[list[str]] = None
    selection_latency_ms: Optional[int] = None


class MemoryMethodOneRetrievalCompleted(BasePayload):
    """memory.method_one.retrieval.completed"""
    result_count: int
    product_caller: Optional[str] = None
    transaction_id: Optional[str] = None
    retrieval_latency_ms: Optional[float] = None
    total_latency_ms: Optional[int] = None


# ─────────────────────────────────────────────────────────────────────────────
# ARC Pipeline (7 Steps)
# ─────────────────────────────────────────────────────────────────────────────

class MemoryArcQueryOptimized(BasePayload):
    """memory.arc.query.optimized — Step 1"""
    original_query_hash: str
    optimized_query_count: int
    latency_ms: int


class MemoryArcVectorRetrieved(BasePayload):
    """memory.arc.vector.retrieved — Step 2"""
    sub_query_count: int
    collection_count: int
    result_count: int
    latency_ms: int


class MemoryArcEntityIdentified(BasePayload):
    """memory.arc.entity.identified — Step 3"""
    entity_count: int
    source_ids: list[str]


class MemoryArcEntitySelected(BasePayload):
    """memory.arc.entity.selected — Step 4"""
    candidate_count: int
    selected_count: int
    selected_entity_ids: list[str]
    latency_ms: int


class MemoryArcCompanionLoaded(BasePayload):
    """memory.arc.companion.loaded — Step 5"""
    entity_count: int
    loaded_fields: list[str]
    total_tokens_loaded: int
    latency_ms: int


class MemoryArcCompanionSummarized(BasePayload):
    """memory.arc.companion.summarized — Step 6"""
    summary_char_length: int
    latency_ms: int


class MemoryArcResultPackaged(BasePayload):
    """memory.arc.result.packaged — Step 7"""
    entity_count: int
    total_pipeline_latency_ms: int
    result_size_bytes: int


# ─────────────────────────────────────────────────────────────────────────────
# Token Usage Events
# ─────────────────────────────────────────────────────────────────────────────

class MemoryLlmAnswerTokenUsage(TokenUsagePayload):
    """memory.llm.answer.token_usage"""


class MemoryLlmRerankTokenUsage(TokenUsagePayload):
    """memory.llm.rerank.token_usage"""


class MemoryArcQueryOptimizerTokenUsage(TokenUsagePayload):
    """memory.arc.query_optimizer.token_usage"""


class MemoryArcEntitySelectorTokenUsage(TokenUsagePayload):
    """memory.arc.entity_selector.token_usage"""


class MemoryMethodOneSaTokenUsage(TokenUsagePayload):
    """memory.method_one.sa.token_usage"""


class MemoryLlmEmbeddingTokenUsage(TokenUsagePayload):
    """memory.llm.embedding.token_usage"""
