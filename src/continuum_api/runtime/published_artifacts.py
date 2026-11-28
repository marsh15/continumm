"""Owner-scoped patch and evidence exports for completed publication."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy import Engine, text

from continuum_api.approvals.manifest import digest_manifest
from continuum_api.artifacts.archives import verify_archive
from continuum_api.artifacts.patches import DownloadPatchError, render_download_patch
from continuum_api.runtime.approvals import (
    ApprovalError,
    ApprovalNotFound,
    ApprovalObjectStorage,
    PublicationFactsProvider,
    _canonical_json,
    _patch_rows,
    _validate_publication_facts,
)
from continuum_api.runtime.persistence import Principal, RuntimeRepository
from continuum_api.validation.contracts import ValidationEvidence

DownloadKind = Literal["patch", "evidence"]


class PublishedArtifacts(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    artifact_id: UUID
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class PublishedArtifactDownload:
    name: str
    media_type: str
    data: bytes


class PublishedArtifactService:
    def __init__(
        self,
        engine: Engine,
        principal: Principal,
        storage: ApprovalObjectStorage,
        publication_facts: PublicationFactsProvider,
    ) -> None:
        self._engine = engine
        self._principal = principal
        self._storage = storage
        self._publication_facts = publication_facts

    async def list_for_run(self, run_id: UUID) -> PublishedArtifacts:
        published = await asyncio.to_thread(self._load, run_id, None)
        await self._authorize(published)
        await self._recheck(published)
        return PublishedArtifacts(
            artifact_id=published["artifact_id"], expires_at=published["expires_at"]
        )

    async def download(self, artifact_id: UUID, kind: DownloadKind) -> PublishedArtifactDownload:
        published = await asyncio.to_thread(self._load, None, artifact_id)
        await self._authorize(published)
        manifest, evidence = await asyncio.to_thread(_validate_publication, published)
        if kind == "patch":
            try:
                await self._storage.check_private_bucket()
                baseline_bytes = await self._storage.download(published["baseline_object_key"])
                candidate_bytes = await self._storage.download(published["candidate_object_key"])
                data = await asyncio.to_thread(
                    _make_patch, published, manifest, baseline_bytes, candidate_bytes
                )
            except DownloadPatchError as error:
                raise ApprovalError(str(error)) from None
            except ApprovalError:
                raise
            except Exception:
                raise ApprovalError("artifact_restore_failed") from None
            extension, media_type = "patch", "text/x-diff"
        else:
            data = (
                _canonical_json(
                    {
                        "run_id": str(published["run_id"]),
                        "approval_id": str(published["approval_id"]),
                        "manifest_sha256": bytes(published["manifest_sha256"]).hex(),
                        "evidence_result_id": str(published["evidence_result_id"]),
                        "evidence_result_sha256": bytes(published["evidence_sha256"]).hex(),
                        "validation": evidence.model_dump(mode="json"),
                    }
                )
                + b"\n"
            )
            extension, media_type = "json", "application/json"
        # Storage and patch rendering can outlive access or retention changes.
        await self._authorize(published)
        await self._recheck(published)
        return PublishedArtifactDownload(
            name=f"continumm-{published['run_id']}-{kind}.{extension}",
            media_type=media_type,
            data=data,
        )

    async def _authorize(self, row: dict[str, Any]) -> None:
        try:
            facts = await self._publication_facts.current(
                row["repository_id"], row["github_user_id"]
            )
        except ApprovalError:
            raise
        except Exception:
            raise ApprovalError("repository_authorization_pending") from None
        _validate_publication_facts(facts, row["repository_id"], row["github_user_id"])

    async def _recheck(self, row: dict[str, Any]) -> None:
        latest = await asyncio.to_thread(self._load, row["run_id"], row["artifact_id"])
        if latest != row:
            raise ApprovalError("artifact_publication_changed")

    def _load(self, run_id: UUID | None, artifact_id: UUID | None) -> dict[str, Any]:
        with self._engine.begin() as connection:
            RuntimeRepository(connection, self._principal)
            row = (
                connection.execute(
                    text(
                        "SELECT run.run_id, run.revision, "
                        "run.github_repository_id AS repository_id, "
                        "member.github_user_id, approval.approval_id, approval.manifest, "
                        "approval.manifest_sha256, approval.candidate_artifact_id AS artifact_id, "
                        "evidence.result_id AS evidence_result_id, "
                        "evidence.payload AS evidence_payload, "
                        "evidence.result_sha256 AS evidence_sha256, "
                        "candidate.object_key AS candidate_object_key, "
                        "candidate.archive_sha256 AS candidate_archive_sha256, "
                        "candidate.tree_sha256 AS candidate_tree_sha256, "
                        "baseline.upload_id AS baseline_id, "
                        "baseline.object_key AS baseline_object_key, "
                        "baseline.archive_sha256 AS baseline_archive_sha256, "
                        "baseline.tree_sha256 AS baseline_tree_sha256, "
                        "LEAST(run.content_expires_at, candidate.content_expires_at, "
                        "baseline.content_expires_at) AS expires_at "
                        "FROM runtime_private.runs AS run "
                        "JOIN runtime_private.users AS member ON member.user_id=run.owner_id "
                        "JOIN runtime_private.approvals AS approval "
                        "ON (approval.owner_id, approval.run_id, approval.revision)="
                        "(run.owner_id, run.run_id, run.revision) "
                        "JOIN runtime_private.accepted_results AS evidence "
                        "ON (evidence.owner_id,evidence.run_id,evidence.result_id)="
                        "(approval.owner_id,approval.run_id,approval.evidence_result_id) "
                        "JOIN runtime_private.artifact_uploads AS candidate "
                        "ON (candidate.owner_id,candidate.run_id,candidate.upload_id)="
                        "(approval.owner_id,approval.run_id,approval.candidate_artifact_id) "
                        "JOIN runtime_private.artifact_uploads AS baseline "
                        "ON baseline.owner_id=run.owner_id AND baseline.run_id=run.run_id "
                        "AND baseline.upload_id::text=evidence.payload->'approval_validation'"
                        "->>'baseline_artifact_id' "
                        "WHERE run.owner_id=:owner "
                        "AND (CAST(:run AS uuid) IS NULL OR run.run_id=:run) "
                        "AND (CAST(:artifact AS uuid) IS NULL OR candidate.upload_id=:artifact) "
                        "AND run.status='succeeded' AND run.content_deleted_at IS NULL "
                        "AND member.status='active' AND approval.status='approved' "
                        "AND candidate.status='committed' AND baseline.status='committed' "
                        "AND LEAST(run.content_expires_at, candidate.content_expires_at, "
                        "baseline.content_expires_at)>clock_timestamp() "
                        "AND EXISTS (SELECT 1 FROM runtime_private.accepted_results AS completion "
                        "WHERE completion.owner_id=run.owner_id AND completion.run_id=run.run_id "
                        "AND completion.run_status='succeeded' "
                        "AND completion.payload->>'publication'='confirmed' "
                        "AND completion.payload->>'approval_id'=approval.approval_id::text "
                        "AND completion.payload->>'manifest_sha256'="
                        "encode(approval.manifest_sha256,'hex'))"
                    ),
                    {"owner": self._principal.account_id, "run": run_id, "artifact": artifact_id},
                )
                .mappings()
                .one_or_none()
            )
        if row is None:
            raise ApprovalNotFound()
        return dict(row)


def _validate_publication(row: dict[str, Any]) -> tuple[dict[str, Any], ValidationEvidence]:
    try:
        manifest: dict[str, Any] = row["manifest"]
        _, manifest_sha = digest_manifest(manifest)
        payload: dict[str, Any] = row["evidence_payload"]
        evidence = ValidationEvidence.model_validate_json(
            _canonical_json(payload["approval_validation"]), strict=True
        )
        if (
            manifest_sha != row["manifest_sha256"]
            or manifest["run_id"] != str(row["run_id"])
            or manifest["revision"] != row["revision"]
            or manifest["repository"]["id"] != row["repository_id"]
            or hashlib.sha256(_canonical_json(payload)).digest() != row["evidence_sha256"]
            or payload["run_revision"] != row["revision"]
            or payload["candidate_artifact_id"] != str(row["artifact_id"])
            or manifest["validation"]["evidence_result_id"] != str(row["evidence_result_id"])
            or manifest["validation"]["evidence_result_sha256"] != row["evidence_sha256"].hex()
            or evidence.baseline_artifact_id != row["baseline_id"]
            or evidence.baseline.source_archive_sha256 != row["baseline_archive_sha256"].hex()
            or evidence.baseline.source_tree_sha256 != row["baseline_tree_sha256"].hex()
            or evidence.candidate_archive_sha256 != row["candidate_archive_sha256"].hex()
            or evidence.candidate_source_tree_sha256 != row["candidate_tree_sha256"].hex()
            or manifest["candidate"]["checkpoint_id"] != str(row["artifact_id"])
            or manifest["candidate"]["archive_sha256"] != evidence.candidate_archive_sha256
            or manifest["candidate"]["source_tree_sha256"] != evidence.candidate_source_tree_sha256
        ):
            raise ValueError("published artifact binding mismatch")
    except Exception:
        raise ApprovalError("artifact_integrity_invalid") from None
    return manifest, evidence


def _make_patch(
    row: dict[str, Any], manifest: dict[str, Any], baseline_bytes: bytes, candidate_bytes: bytes
) -> bytes:
    baseline = verify_archive(
        baseline_bytes,
        expected_archive_sha256=row["baseline_archive_sha256"].hex(),
        expected_tree_sha256=row["baseline_tree_sha256"].hex(),
    )
    candidate = verify_archive(
        candidate_bytes,
        expected_archive_sha256=row["candidate_archive_sha256"].hex(),
        expected_tree_sha256=row["candidate_tree_sha256"].hex(),
    )
    changed = _patch_rows(baseline.files, candidate.files)
    if (
        changed != manifest["candidate"]["changed_paths"]
        or hashlib.sha256(_canonical_json(changed)).hexdigest()
        != manifest["candidate"]["patch_sha256"]
    ):
        raise ApprovalError("artifact_integrity_invalid")
    return render_download_patch(baseline, candidate, (entry["path"] for entry in changed))
