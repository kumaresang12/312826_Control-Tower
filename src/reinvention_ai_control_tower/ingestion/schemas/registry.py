"""
Registry mapping event_type strings to their Pydantic payload model classes.

Usage:
    from .registry import PAYLOAD_REGISTRY
    model_cls = PAYLOAD_REGISTRY.get(event_type)          # None → unknown type
    payload   = model_cls.model_validate(raw_payload_dict) if model_cls else None
"""
from __future__ import annotations

from typing import Type

from .base import BasePayload
from .llm import LlmUsageRecorded
from .canvas import (
    CanvasCTTaskProjectDetailsUpdated,
    CanvasCTTaskTeamMemberAdded,
    CanvasCTTaskTeamMemberRemoved,
    CanvasCTTaskProjectArchived,
    CanvasCTTaskProjectRestored,
    CanvasCTTaskTaskAssigned,
    CanvasCTTaskTaskUnassigned,
    CanvasProjectCreated,
    CanvasProjectFailed,
    CanvasJourneyCreated,
    CanvasJourneyPhaseAdded,
    CanvasJourneyPhaseUpdated,
    CanvasJourneyStepAdded,
    CanvasJourneyStepUpdated,
    CanvasJourneyStepRemoved,
    CanvasJourneyStepTeamMemberAdded,
    CanvasJourneyStepTeamMemberRemoved,
    CanvasJourneyStepCreationFailed,
    CanvasTaskAssignFailed,
    CanvasSessionCreated,
    CanvasSessionUpdated,
    CanvasSessionCreateFailed,
)
from .memory import (
    MemoryApiRequestReceived,
    MemoryApiResponseSent,
    MemoryApiHealthCheck,
    MemoryAuthTokenValidated,
    MemoryAuthTokenFailed,
    MemoryTenantConfigValidated,
    MemoryTenantConfigNotFound,
    MemoryIngestionRequestReceived,
    MemoryIngestionZipExtracted,
    MemoryIngestionFileRejected,
    MemoryIngestionDuplicateDetected,
    MemoryIngestionStatusPending,
    MemoryIngestionMinioUploadCompleted,
    MemoryIngestionKafkaEventPublished,
    MemoryIngestionKafkaPublishFailed,
    MemoryIngestionKafkaEventConsumed,
    MemoryIngestionDocumentParsingStarted,
    MemoryIngestionDocumentParsingCompleted,
    MemoryIngestionDocumentParsingFailed,
    MemoryIngestionChunkingCompleted,
    MemoryIngestionEmbeddingCompleted,
    MemoryIngestionEmbeddingFailed,
    MemoryIngestionTopicAssigned,
    MemoryIngestionVersionMarked,
    MemoryIngestionCompleted,
    MemoryIngestionFailed,
    MemoryIngestionDlqRouted,
    MemoryIngestionAmendmentDetected,
    MemoryIngestionMappingJson,
    MemoryIngestionMappingLegacy,
    MemoryRetrievalRequestReceived,
    MemoryRetrievalQueryNormalized,
    MemoryRetrievalSourceIdResolved,
    MemoryRetrievalCollectionResolved,
    MemoryRetrievalCacheHit,
    MemoryRetrievalCacheMiss,
    MemoryRetrievalVectorSearchExecuted,
    MemoryRetrievalDeduplicationCompleted,
    MemoryRetrievalRerankingExecuted,
    MemoryRetrievalLlmSummaryGenerated,
    MemoryRetrievalResultCached,
    MemoryRetrievalCompleted,
    MemoryRetrievalFailed,
    MemoryProjectInitRequested,
    MemoryProjectDuplicateDetected,
    MemoryProjectMilvusCollectionCreated,
    MemoryProjectMetadataPersisted,
    MemoryProjectInitFailed,
    MemoryProjectMilvusCollectionDropped,
    MemoryMethodOneRetrievalStarted,
    MemoryMethodOneSaSelected,
    MemoryMethodOneRetrievalCompleted,
    MemoryArcQueryOptimized,
    MemoryArcVectorRetrieved,
    MemoryArcEntityIdentified,
    MemoryArcEntitySelected,
    MemoryArcCompanionLoaded,
    MemoryArcCompanionSummarized,
    MemoryArcResultPackaged,
    MemoryLlmAnswerTokenUsage,
    MemoryLlmRerankTokenUsage,
    MemoryArcQueryOptimizerTokenUsage,
    MemoryArcEntitySelectorTokenUsage,
    MemoryMethodOneSaTokenUsage,
    MemoryLlmEmbeddingTokenUsage,
)
from .tools import (
    ToolsToolRegistered,
    ToolsToolDeprecated,
    ToolsToolRetired,
    ToolsTenantKillSwitchUpdated,
    ToolsToolInvokedBackend,
    ToolsToolFailedBackend,
    ToolsToolCompletedBackend,
    ToolsToolInvokedMcp,
    ToolsToolFailedMcp,
    ToolsToolCompletedMcp,
    ToolsArtifactCreated,
    ToolsArtifactVersioned,
    ToolsArtifactDeleted,
)

PAYLOAD_REGISTRY: dict[str, Type[BasePayload]] = {
    # ── Cross-cutting LLM usage ───────────────────────────────────────────────
    "llm.usage.recorded": LlmUsageRecorded,
    "tools.llm.usage.recorded": LlmUsageRecorded,

    # ── Canvas — tools.control_tower_task.* ──────────────────────────────────
    "tools.control_tower_task.project_details_updated": CanvasCTTaskProjectDetailsUpdated,
    "tools.control_tower_task.team_member_added": CanvasCTTaskTeamMemberAdded,
    "tools.control_tower_task.team_member_removed": CanvasCTTaskTeamMemberRemoved,
    "tools.control_tower_task.project_archived": CanvasCTTaskProjectArchived,
    "tools.control_tower_task.project_restored": CanvasCTTaskProjectRestored,
    "tools.control_tower_task.task_assigned": CanvasCTTaskTaskAssigned,
    "tools.control_tower_task.task_unassigned": CanvasCTTaskTaskUnassigned,

    # ── Canvas — project.* ───────────────────────────────────────────────────
    "project.created": CanvasProjectCreated,
    "project.failed": CanvasProjectFailed,

    # ── Canvas — journey.* ───────────────────────────────────────────────────
    "journey.created": CanvasJourneyCreated,

    # ── Canvas — journey_phase.* ─────────────────────────────────────────────
    "journey_phase.added": CanvasJourneyPhaseAdded,
    "journey_phase.updated": CanvasJourneyPhaseUpdated,

    # ── Canvas — journey_step.* ──────────────────────────────────────────────
    "journey_step.added": CanvasJourneyStepAdded,
    "journey_step.updated": CanvasJourneyStepUpdated,
    "journey_step.removed": CanvasJourneyStepRemoved,
    "journey_step.team_member.added": CanvasJourneyStepTeamMemberAdded,
    "journey_step.team_member.removed": CanvasJourneyStepTeamMemberRemoved,
    "journey_step.creation_failed": CanvasJourneyStepCreationFailed,

    # ── Canvas — canvas.task.* ───────────────────────────────────────────────
    "canvas.task.assign_failed": CanvasTaskAssignFailed,

    # ── Canvas — session.* ───────────────────────────────────────────────────
    "session.created": CanvasSessionCreated,
    "session.updated": CanvasSessionUpdated,
    "session.create_failed": CanvasSessionCreateFailed,

    # ── Memory — API layer ────────────────────────────────────────────────────
    "memory.api.request.received": MemoryApiRequestReceived,
    "memory.api.response.sent": MemoryApiResponseSent,
    "memory.api.health.check": MemoryApiHealthCheck,

    # ── Memory — Auth ─────────────────────────────────────────────────────────
    "memory.auth.token.validated": MemoryAuthTokenValidated,
    "memory.auth.token.failed": MemoryAuthTokenFailed,
    "memory.tenant.config.validated": MemoryTenantConfigValidated,
    "memory.tenant.config.not_found": MemoryTenantConfigNotFound,

    # ── Memory — Ingestion ────────────────────────────────────────────────────
    "memory.ingestion.request.received": MemoryIngestionRequestReceived,
    "memory.ingestion.zip.extracted": MemoryIngestionZipExtracted,
    "memory.ingestion.file.rejected": MemoryIngestionFileRejected,
    "memory.ingestion.duplicate.detected": MemoryIngestionDuplicateDetected,
    "memory.ingestion.status.pending": MemoryIngestionStatusPending,
    "memory.ingestion.minio.upload.completed": MemoryIngestionMinioUploadCompleted,
    "memory.ingestion.kafka.event.published": MemoryIngestionKafkaEventPublished,
    "memory.ingestion.kafka.publish.failed": MemoryIngestionKafkaPublishFailed,
    "memory.ingestion.kafka.event.consumed": MemoryIngestionKafkaEventConsumed,
    "memory.ingestion.document.parsing.started": MemoryIngestionDocumentParsingStarted,
    "memory.ingestion.document.parsing.completed": MemoryIngestionDocumentParsingCompleted,
    "memory.ingestion.document.parsing.failed": MemoryIngestionDocumentParsingFailed,
    "memory.ingestion.chunking.completed": MemoryIngestionChunkingCompleted,
    "memory.ingestion.embedding.completed": MemoryIngestionEmbeddingCompleted,
    "memory.ingestion.embedding.failed": MemoryIngestionEmbeddingFailed,
    "memory.ingestion.topic.assigned": MemoryIngestionTopicAssigned,
    "memory.ingestion.version.marked": MemoryIngestionVersionMarked,
    "memory.ingestion.completed": MemoryIngestionCompleted,
    "memory.ingestion.failed": MemoryIngestionFailed,
    "memory.ingestion.dlq.routed": MemoryIngestionDlqRouted,
    "memory.ingestion.amendment.detected": MemoryIngestionAmendmentDetected,
    "memory.ingestion.mapping.json": MemoryIngestionMappingJson,
    "memory.ingestion.mapping.legacy": MemoryIngestionMappingLegacy,

    # ── Memory — Retrieval ────────────────────────────────────────────────────
    "memory.retrieval.request.received": MemoryRetrievalRequestReceived,
    "memory.retrieval.query.normalized": MemoryRetrievalQueryNormalized,
    "memory.retrieval.source_id.resolved": MemoryRetrievalSourceIdResolved,
    "memory.retrieval.collection.resolved": MemoryRetrievalCollectionResolved,
    "memory.retrieval.cache.hit": MemoryRetrievalCacheHit,
    "memory.retrieval.cache.miss": MemoryRetrievalCacheMiss,
    "memory.retrieval.vector_search.executed": MemoryRetrievalVectorSearchExecuted,
    "memory.retrieval.deduplication.completed": MemoryRetrievalDeduplicationCompleted,
    "memory.retrieval.reranking.executed": MemoryRetrievalRerankingExecuted,
    "memory.retrieval.llm_summary.generated": MemoryRetrievalLlmSummaryGenerated,
    "memory.retrieval.result.cached": MemoryRetrievalResultCached,
    "memory.retrieval.completed": MemoryRetrievalCompleted,
    "memory.retrieval.failed": MemoryRetrievalFailed,

    # ── Memory — Project management ───────────────────────────────────────────
    "memory.project.init.requested": MemoryProjectInitRequested,
    "memory.project.duplicate.detected": MemoryProjectDuplicateDetected,
    "memory.project.milvus_collection.created": MemoryProjectMilvusCollectionCreated,
    "memory.project.metadata.persisted": MemoryProjectMetadataPersisted,
    "memory.project.init.failed": MemoryProjectInitFailed,
    "memory.project.milvus_collection.dropped": MemoryProjectMilvusCollectionDropped,

    # ── Memory — Method One ───────────────────────────────────────────────────
    "memory.method_one.retrieval.started": MemoryMethodOneRetrievalStarted,
    "memory.method_one.sa.selected": MemoryMethodOneSaSelected,
    "memory.method_one.retrieval.completed": MemoryMethodOneRetrievalCompleted,

    # ── Memory — ARC pipeline ─────────────────────────────────────────────────
    "memory.arc.query.optimized": MemoryArcQueryOptimized,
    "memory.arc.vector.retrieved": MemoryArcVectorRetrieved,
    "memory.arc.entity.identified": MemoryArcEntityIdentified,
    "memory.arc.entity.selected": MemoryArcEntitySelected,
    "memory.arc.companion.loaded": MemoryArcCompanionLoaded,
    "memory.arc.companion.summarized": MemoryArcCompanionSummarized,
    "memory.arc.result.packaged": MemoryArcResultPackaged,

    # ── Memory — Token usage ──────────────────────────────────────────────────
    "memory.llm.answer.token_usage": MemoryLlmAnswerTokenUsage,
    "memory.llm.rerank.token_usage": MemoryLlmRerankTokenUsage,
    "memory.arc.query_optimizer.token_usage": MemoryArcQueryOptimizerTokenUsage,
    "memory.arc.entity_selector.token_usage": MemoryArcEntitySelectorTokenUsage,
    "memory.method_one.sa.token_usage": MemoryMethodOneSaTokenUsage,
    "memory.llm.embedding.token_usage": MemoryLlmEmbeddingTokenUsage,

    # ── Tools — Lifecycle ─────────────────────────────────────────────────────
    "tools.tool.registered": ToolsToolRegistered,
    "tools.tool.deprecated": ToolsToolDeprecated,
    "tools.tool.retired": ToolsToolRetired,
    "tools.tenant.kill_switch_updated": ToolsTenantKillSwitchUpdated,

    # ── Tools — Invocation (Backend) ──────────────────────────────────────────
    "tools.tool.invoked": ToolsToolInvokedBackend,   # default; source disambiguated at runtime
    "tools.tool.failed": ToolsToolFailedBackend,
    "tools.tool.completed": ToolsToolCompletedBackend,

    # ── Tools — Invocation (MCP) ──────────────────────────────────────────────
    "tools.tool.invoked.mcp": ToolsToolInvokedMcp,
    "tools.tool.failed.mcp": ToolsToolFailedMcp,
    "tools.tool.completed.mcp": ToolsToolCompletedMcp,

    # ── Tools — Artifact ──────────────────────────────────────────────────────
    "tools.artifact.created": ToolsArtifactCreated,
    "tools.artifact.versioned": ToolsArtifactVersioned,
    "tools.artifact.deleted": ToolsArtifactDeleted,
}
