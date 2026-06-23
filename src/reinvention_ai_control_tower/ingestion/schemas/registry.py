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
from .llm import LlmUsageRecorded, LitellmSpendRecorded
from .canvas import (
    CanvasProjectCreated,
    CanvasProjectFailed,
    CanvasProjectUpdated,
    CanvasProjectDetailsUpdated,
    CanvasProjectMemberAdded,
    CanvasProjectMemberRemoved,
    CanvasProjectTeamMemberAdded,
    CanvasProjectTeamMemberRemoved,
    CanvasProjectArchived,
    CanvasProjectRestored,
    CanvasProjectDeleted,
    CanvasJourneyCreated,
    CanvasJourneyDeleted,
    CanvasJourneyPhaseAdded,
    CanvasJourneyPhaseUpdated,
    CanvasJourneyPhaseRemoved,
    CanvasJourneyPhaseCreationFailed,
    CanvasJourneyPhaseRestored,
    CanvasJourneyStepAdded,
    CanvasJourneyStepUpdated,
    CanvasJourneyStepRemoved,
    CanvasJourneyStepRestored,
    CanvasJourneyStepTeamMemberAdded,
    CanvasJourneyStepTeamMemberRemoved,
    CanvasJourneyStepCreationFailed,
    CanvasTaskAssignFailed,
    CanvasTaskAssigned,
    CanvasTaskUnassigned,
    CanvasTaskCompleted,
    CanvasTaskCreationFailed,
    CanvasSessionCreated,
    CanvasSessionUpdated,
    CanvasSessionDeleted,
    CanvasSessionRestored,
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
from .hub import (
    HubWorkflowStarted,
    HubWorkflowCompleted,
    HubWorkflowFailed,
    HubWorkflowStepStarted,
    HubWorkflowStepCompleted,
    HubWorkflowStepFailed,
    HubStreamStarted,
    HubStreamCompleted,
    HubJourneyExecutionStarted,
    HubJourneyExecutionCompleted,
    HubStepExecutionStarted,
    HubStepExecutionCompleted,
    HubStepExecutionFailed,
    HubStepExecutionRetry,
    HubResourceNotFound,
    HubAuthFailed,
    HubStateConflict,
)
from .connectors import (
    ConnectorsConnectorInvoked,
    ConnectorsConnectorCompleted,
    ConnectorsConnectorFailed,
    ConnectorsSyncStarted,
    ConnectorsSyncCompleted,
    ConnectorsSyncFailed,
)
from .marketplace import (
    MarketplaceAssetPublished,
    MarketplaceAssetInstalled,
    MarketplaceAssetUninstalled,
    MarketplaceAssetUpdated,
    MarketplaceAssetUnpublished,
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
    "litellm.spend.recorded": LitellmSpendRecorded,


    # ── Canvas — canvas.project.* ────────────────────────────────────────────
    "canvas.project.created": CanvasProjectCreated,
    "canvas.project.failed": CanvasProjectFailed,
    "canvas.project.updated": CanvasProjectUpdated,
    "canvas.project.details_updated": CanvasProjectDetailsUpdated,
    "canvas.project.member_added": CanvasProjectMemberAdded,
    "canvas.project.member_removed": CanvasProjectMemberRemoved,
    "canvas.project.team_member.added": CanvasProjectTeamMemberAdded,
    "canvas.project.team_member.removed": CanvasProjectTeamMemberRemoved,
    "canvas.project.archived": CanvasProjectArchived,
    "canvas.project.restored": CanvasProjectRestored,
    "canvas.project.deleted": CanvasProjectDeleted,

    # ── Canvas — canvas.journey.* ────────────────────────────────────────────
    "canvas.journey.created": CanvasJourneyCreated,
    "canvas.journey.deleted": CanvasJourneyDeleted,

    # ── Canvas — canvas.journey_phase.* ──────────────────────────────────────
    "canvas.journey_phase.added": CanvasJourneyPhaseAdded,
    "canvas.journey_phase.updated": CanvasJourneyPhaseUpdated,
    "canvas.journey_phase.removed": CanvasJourneyPhaseRemoved,
    "canvas.journey_phase.creation_failed": CanvasJourneyPhaseCreationFailed,
    "canvas.journey_phase.restored": CanvasJourneyPhaseRestored,

    # ── Canvas — canvas.journey_step.* ───────────────────────────────────────
    "canvas.journey_step.added": CanvasJourneyStepAdded,
    "canvas.journey_step.updated": CanvasJourneyStepUpdated,
    "canvas.journey_step.removed": CanvasJourneyStepRemoved,
    "canvas.journey_step.restored": CanvasJourneyStepRestored,
    "canvas.journey_step.team_member.added": CanvasJourneyStepTeamMemberAdded,
    "canvas.journey_step.team_member.removed": CanvasJourneyStepTeamMemberRemoved,
    "canvas.journey_step.creation_failed": CanvasJourneyStepCreationFailed,

    # ── Canvas — canvas.task.* ───────────────────────────────────────────────
    "canvas.task.assign_failed": CanvasTaskAssignFailed,
    "canvas.task.assigned": CanvasTaskAssigned,
    "canvas.task.unassigned": CanvasTaskUnassigned,
    "canvas.task.completed": CanvasTaskCompleted,
    "canvas.task.creation_failed": CanvasTaskCreationFailed,

    # ── Canvas — canvas.session.* ────────────────────────────────────────────
    "canvas.session.created": CanvasSessionCreated,
    "canvas.session.updated": CanvasSessionUpdated,
    "canvas.session.deleted": CanvasSessionDeleted,
    "canvas.session.restored": CanvasSessionRestored,
    "canvas.session.create_failed": CanvasSessionCreateFailed,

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

    # ── Hub — Workflow lifecycle ──────────────────────────────────────────────
    "hub.workflow.started": HubWorkflowStarted,
    "hub.workflow.completed": HubWorkflowCompleted,
    "hub.workflow.failed": HubWorkflowFailed,
    "hub.workflow.step.started": HubWorkflowStepStarted,
    "hub.workflow.step.completed": HubWorkflowStepCompleted,
    "hub.workflow.step.failed": HubWorkflowStepFailed,
    "hub.stream.started": HubStreamStarted,
    "hub.stream.completed": HubStreamCompleted,
    "hub.journey.execution.started": HubJourneyExecutionStarted,
    "hub.journey.execution.completed": HubJourneyExecutionCompleted,
    "hub.step.execution.started": HubStepExecutionStarted,
    "hub.step.execution.completed": HubStepExecutionCompleted,
    "hub.step.execution.failed": HubStepExecutionFailed,
    "hub.step.execution.retry": HubStepExecutionRetry,
    "hub.resource.not_found": HubResourceNotFound,
    "hub.auth.failed": HubAuthFailed,
    "hub.state.conflict": HubStateConflict,

    # ── Connectors — Lifecycle ────────────────────────────────────────────────
    "connectors.connector.invoked": ConnectorsConnectorInvoked,
    "connectors.connector.completed": ConnectorsConnectorCompleted,
    "connectors.connector.failed": ConnectorsConnectorFailed,
    "connectors.sync.started": ConnectorsSyncStarted,
    "connectors.sync.completed": ConnectorsSyncCompleted,
    "connectors.sync.failed": ConnectorsSyncFailed,

    # ── Marketplace — Asset lifecycle ─────────────────────────────────────────
    "marketplace.asset.published": MarketplaceAssetPublished,
    "marketplace.asset.installed": MarketplaceAssetInstalled,
    "marketplace.asset.uninstalled": MarketplaceAssetUninstalled,
    "marketplace.asset.updated": MarketplaceAssetUpdated,
    "marketplace.asset.unpublished": MarketplaceAssetUnpublished,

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
