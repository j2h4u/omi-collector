"""SQLite schema DDL, validation, and upgrade helpers for Collector state."""

from __future__ import annotations

import sqlite3
from typing import cast

SCHEMA_VERSION = 5
V4_SCHEMA_VERSION = 4
PREVIOUS_SCHEMA_VERSION = 3
LEGACY_SCHEMA_VERSION = 2


class StateDBError(RuntimeError):
    """The Collector state database is unsupported, invalid, or unavailable."""

    def __init__(self, message: str, *, sqlite_errorcode: int | None = None) -> None:
        super().__init__(message)
        self.sqlite_errorcode = sqlite_errorcode


def fetchone(cursor: sqlite3.Cursor) -> sqlite3.Row | None:
    try:
        result = cast(object, cursor.fetchone())
    finally:
        cursor.close()
    if result is not None and not isinstance(result, sqlite3.Row):
        raise StateDBError("state database returned an invalid row")
    return result


def fetchall(cursor: sqlite3.Cursor) -> list[sqlite3.Row]:
    try:
        result = cast(object, cursor.fetchall())
    finally:
        cursor.close()
    if not isinstance(result, list):
        raise StateDBError("state database returned invalid rows")
    rows: list[sqlite3.Row] = []
    for row in cast(list[object], result):
        if not isinstance(row, sqlite3.Row):
            raise StateDBError("state database returned an invalid row")
        rows.append(row)
    return rows


def row_text(row: sqlite3.Row, column: int | str) -> str:
    value = cast(object, row[column])
    if not isinstance(value, str):
        raise StateDBError("state database row text is invalid")
    return value


def row_int(row: sqlite3.Row, column: int | str) -> int:
    value = cast(object, row[column])
    if type(value) is not int:
        raise StateDBError("state database row integer is invalid")
    return value


def user_version(connection: sqlite3.Connection) -> int:
    row = fetchone(connection.execute("PRAGMA user_version"))
    if row is None:
        raise StateDBError("state database schema version is unavailable")
    return row_int(row, 0)


def validate_state_schema(connection: sqlite3.Connection) -> None:
    """Validate that the mutable JSON state table matches the expected layout."""

    rows = fetchall(connection.execute("PRAGMA table_info(state)"))
    columns = tuple(
        (row_text(row, "name"), row_text(row, "type").upper(), row_int(row, "notnull"), row_int(row, "pk"))
        for row in rows
    )
    expected = (("kind", "TEXT", 1, 1), ("id", "TEXT", 1, 2), ("payload", "TEXT", 1, 0))
    if columns != expected:
        raise StateDBError("state database table is unsupported")


_AUDIO_TABLES = (
    "capture_source",
    "capture_record",
    "capture_tail",
    "capture_conflict",
    "capture_evidence",
    "capture_evidence_chunk",
    "publication_cohort",
    "publication_cohort_member",
    "ready_output_stage",
    "ready_stage_range",
    "ready_replay_proof",
    "ready_replay_proof_page",
    "ready_v2_output_stage",
    "ready_v2_stage_range",
    "capture_historical_custody",
    "capture_read_leg",
    "capture_framing_incident",
    "capture_recovery_candidate",
    "capture_observation",
    "capture_observation_chunk",
)


def _ddl(*parts: str) -> str:
    return "".join(parts)


_V4_AUDIO_DDL = (
    _ddl(
        "CREATE TABLE capture_source ("
        "source_id TEXT PRIMARY KEY NOT NULL CHECK (length(source_id) = 32 AND lower(source_id) = source_id AND source_id NOT GLOB '*[^0-9a-f]*'),"
        "source_type TEXT NOT NULL CHECK (source_type IN ('attempt','draft','quarantine')),"
        "lifecycle TEXT NOT NULL CHECK (lifecycle IN ('prepared','leg_prepared','receiving','interrupted','sealed_waiting','blocked','covered','retiring')),"
        "sequence_start BLOB NOT NULL CHECK (typeof(sequence_start) = 'blob' AND length(sequence_start) = 8),"
        "sequence_limit BLOB NOT NULL CHECK (typeof(sequence_limit) = 'blob' AND length(sequence_limit) = 8),"
        "prepared_start BLOB CHECK (prepared_start IS NULL OR (typeof(prepared_start) = 'blob' AND length(prepared_start) = 8)),"
        "prepared_count INTEGER CHECK (prepared_count IS NULL OR prepared_count BETWEEN 0 AND 4294967295),"
        "read_begin_start BLOB CHECK (read_begin_start IS NULL OR (typeof(read_begin_start) = 'blob' AND length(read_begin_start) = 8)),"
        "read_begin_count INTEGER CHECK (read_begin_count IS NULL OR read_begin_count BETWEEN 0 AND 4294967295),"
        "current_leg_generation INTEGER NOT NULL CHECK (current_leg_generation BETWEEN 0 AND 4294967295),"
        "current_leg_start BLOB NOT NULL CHECK (typeof(current_leg_start) = 'blob' AND length(current_leg_start) = 8),"
        "current_leg_count INTEGER NOT NULL CHECK (current_leg_count BETWEEN 0 AND 4294967295),"
        "committed_count INTEGER NOT NULL DEFAULT 0 CHECK (committed_count BETWEEN 0 AND 4294967295),"
        "committed_sha256 TEXT NOT NULL CHECK (length(committed_sha256) = 64 AND lower(committed_sha256) = committed_sha256 AND committed_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "closure_frontier BLOB CHECK (closure_frontier IS NULL OR (typeof(closure_frontier) = 'blob' AND length(closure_frontier) = 8)),"
        "block_reason TEXT, quarantine_disposition TEXT CHECK (quarantine_disposition IS NULL OR quarantine_disposition IN ('unclassified','published_prefix','unprocessable')) ,"
        "quarantine_opaque INTEGER CHECK (quarantine_opaque IS NULL OR quarantine_opaque IN (0,1)),"
        "terminal_reason TEXT, terminal_time TEXT, retention_deadline TEXT,"
        "certified_prefix_count INTEGER CHECK (certified_prefix_count IS NULL OR certified_prefix_count BETWEEN 0 AND 4294967295),"
        "coverage_digest TEXT CHECK (coverage_digest IS NULL OR (length(coverage_digest) = 64 AND lower(coverage_digest) = coverage_digest AND coverage_digest NOT GLOB '*[^0-9a-f]*')),"
        "retirement_cursor INTEGER CHECK (retirement_cursor IS NULL OR retirement_cursor BETWEEN 0 AND 4294967295),"
        "CHECK (CAST(sequence_start AS BLOB) <= CAST(sequence_limit AS BLOB))"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_record ("
        "source_id TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 0 AND 4294967295),"
        "device_timestamp INTEGER NOT NULL CHECK (device_timestamp BETWEEN 0 AND 4294967295),"
        "payload BLOB NOT NULL CHECK (typeof(payload) = 'blob' AND length(payload) = 440),"
        "utc_timestamp INTEGER CHECK (utc_timestamp IS NULL OR utc_timestamp BETWEEN 0 AND 4294967295),"
        "mapping_revision TEXT CHECK (mapping_revision IS NULL OR (length(mapping_revision) = 64 AND lower(mapping_revision) = mapping_revision AND mapping_revision NOT GLOB '*[^0-9a-f]*')),"
        "PRIMARY KEY (source_id, ordinal), FOREIGN KEY (source_id) REFERENCES capture_source(source_id) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_tail ("
        "source_id TEXT PRIMARY KEY NOT NULL, leg_generation INTEGER NOT NULL CHECK (leg_generation BETWEEN 0 AND 4294967295),"
        "complete_high_water INTEGER NOT NULL CHECK (complete_high_water BETWEEN 0 AND 4294967295),"
        "received_high_water INTEGER NOT NULL CHECK (received_high_water >= 0),"
        "byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0), bytes BLOB NOT NULL CHECK (typeof(bytes) = 'blob' AND length(bytes) BETWEEN 1 AND 443),"
        "CHECK (received_high_water = byte_offset + length(bytes) AND byte_offset = complete_high_water * 444),"
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_conflict ("
        "source_id TEXT NOT NULL, chunk_ordinal INTEGER NOT NULL CHECK (chunk_ordinal BETWEEN 0 AND 4294967295),"
        "leg_generation INTEGER NOT NULL CHECK (leg_generation BETWEEN 0 AND 4294967295), absolute_byte_offset INTEGER NOT NULL CHECK (absolute_byte_offset >= 0),"
        "reason TEXT NOT NULL, bytes BLOB NOT NULL CHECK (typeof(bytes) = 'blob' AND length(bytes) BETWEEN 1 AND 56832),"
        "PRIMARY KEY (source_id, chunk_ordinal), FOREIGN KEY (source_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_evidence ("
        "evidence_id TEXT PRIMARY KEY NOT NULL, source_id TEXT, entry_kind TEXT NOT NULL CHECK (entry_kind IN ('regular','symlink','directory')) ,"
        "original_relative_path TEXT NOT NULL, device INTEGER NOT NULL CHECK (device >= 0), inode INTEGER NOT NULL CHECK (inode >= 0),"
        "mode INTEGER NOT NULL CHECK (mode >= 0), size INTEGER NOT NULL CHECK (size >= 0), sha256 TEXT, symlink_text BLOB,"
        "disposition TEXT CHECK (disposition IS NULL OR disposition IN ('unclassified','published_prefix','unprocessable')), terminal_time TEXT, retention_deadline TEXT, reason TEXT, terminal_reason TEXT,"
        "CHECK ((entry_kind = 'regular' AND sha256 IS NOT NULL AND length(sha256) = 64 AND lower(sha256) = sha256 AND sha256 NOT GLOB '*[^0-9a-f]*' AND symlink_text IS NULL) OR"
        " (entry_kind = 'symlink' AND symlink_text IS NOT NULL AND typeof(symlink_text) = 'blob' AND sha256 IS NULL) OR"
        " (entry_kind = 'directory' AND size = 0 AND sha256 IS NULL AND symlink_text IS NULL)),"
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id) ON DELETE SET NULL"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_evidence_chunk ("
        "evidence_id TEXT NOT NULL, chunk_ordinal INTEGER NOT NULL CHECK (chunk_ordinal BETWEEN 0 AND 4294967295),"
        "bytes BLOB NOT NULL CHECK (typeof(bytes) = 'blob' AND length(bytes) BETWEEN 1 AND 56832), PRIMARY KEY (evidence_id, chunk_ordinal),"
        "FOREIGN KEY (evidence_id) REFERENCES capture_evidence(evidence_id) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE publication_cohort ("
        "cohort_id TEXT PRIMARY KEY NOT NULL, lifecycle TEXT NOT NULL CHECK (lifecycle IN ('unqualified','accepted','staging','complete')),"
        "accepted_permit TEXT, drained_threshold INTEGER CHECK (drained_threshold IS NULL OR drained_threshold >= 0), config_digest TEXT CHECK (config_digest IS NULL OR (length(config_digest) = 64 AND lower(config_digest) = config_digest AND config_digest NOT GLOB '*[^0-9a-f]*')),"
        "closure_frontier BLOB CHECK (closure_frontier IS NULL OR (typeof(closure_frontier) = 'blob' AND length(closure_frontier) = 8)), cursor INTEGER NOT NULL DEFAULT 0 CHECK (cursor >= 0),"
        "accepted_time TEXT"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE publication_cohort_member ("
        "cohort_id TEXT NOT NULL, member_ordinal INTEGER NOT NULL CHECK (member_ordinal BETWEEN 0 AND 4294967295), source_id TEXT NOT NULL,"
        "slice_start INTEGER NOT NULL CHECK (slice_start BETWEEN 0 AND 4294967295), slice_count INTEGER NOT NULL CHECK (slice_count BETWEEN 0 AND 4294967295),"
        "admitted_lifecycle TEXT NOT NULL CHECK (admitted_lifecycle IN ('sealed_waiting','blocked')),"
        "admitted_count INTEGER NOT NULL CHECK (admitted_count BETWEEN 0 AND 4294967295),"
        "admitted_sha256 TEXT NOT NULL CHECK (length(admitted_sha256) = 64 AND lower(admitted_sha256) = admitted_sha256 AND admitted_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "cursor INTEGER NOT NULL DEFAULT 0 CHECK (cursor BETWEEN 0 AND 4294967295), PRIMARY KEY (cohort_id, member_ordinal),"
        "FOREIGN KEY (cohort_id) REFERENCES publication_cohort(cohort_id) ON DELETE CASCADE, FOREIGN KEY (source_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_output_stage ("
        "stage_id TEXT PRIMARY KEY NOT NULL, group_identity TEXT NOT NULL UNIQUE, owned_path TEXT NOT NULL, expected_bundle_digest TEXT NOT NULL CHECK (length(expected_bundle_digest) = 64 AND lower(expected_bundle_digest) = expected_bundle_digest AND expected_bundle_digest NOT GLOB '*[^0-9a-f]*'),"
        "expected_record_count INTEGER NOT NULL CHECK (expected_record_count BETWEEN 0 AND 4294967295), expected_slice_count INTEGER NOT NULL CHECK (expected_slice_count >= 0),"
        "progress_records INTEGER NOT NULL DEFAULT 0 CHECK (progress_records BETWEEN 0 AND 4294967295), progress_slice INTEGER NOT NULL DEFAULT 0 CHECK (progress_slice >= 0),"
        "frozen_device_start INTEGER CHECK (frozen_device_start IS NULL OR frozen_device_start BETWEEN 0 AND 4294967295), frozen_device_end INTEGER CHECK (frozen_device_end IS NULL OR frozen_device_end BETWEEN 0 AND 4294967295),"
        "frozen_utc_start INTEGER CHECK (frozen_utc_start IS NULL OR frozen_utc_start BETWEEN 0 AND 4294967295), frozen_utc_end INTEGER CHECK (frozen_utc_end IS NULL OR frozen_utc_end BETWEEN 0 AND 4294967295),"
        "frozen_mapping_revision TEXT CHECK (frozen_mapping_revision IS NULL OR (length(frozen_mapping_revision) = 64 AND lower(frozen_mapping_revision) = frozen_mapping_revision AND frozen_mapping_revision NOT GLOB '*[^0-9a-f]*')), owner_token TEXT NOT NULL,"
        "failure_reason TEXT CHECK (failure_reason IS NULL OR failure_reason = 'durability_io_error')"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_stage_range ("
        "stage_id TEXT NOT NULL, range_ordinal INTEGER NOT NULL CHECK (range_ordinal BETWEEN 0 AND 4294967295), time_range_ordinal INTEGER NOT NULL CHECK (time_range_ordinal BETWEEN 0 AND 4294967295), source_id TEXT NOT NULL,"
        "start_ordinal INTEGER NOT NULL CHECK (start_ordinal BETWEEN 0 AND 4294967295), record_count INTEGER NOT NULL CHECK (record_count BETWEEN 0 AND 4294967295),"
        "sequence_start BLOB NOT NULL CHECK (length(sequence_start) = 8), next_sequence BLOB NOT NULL CHECK (length(next_sequence) = 8 AND next_sequence > sequence_start),"
        "device_start INTEGER NOT NULL CHECK (device_start BETWEEN 0 AND 4294967295), device_end INTEGER NOT NULL CHECK (device_end BETWEEN 0 AND 4294967295),"
        "utc_start INTEGER CHECK (utc_start IS NULL OR utc_start BETWEEN 0 AND 4294967295), utc_end INTEGER CHECK (utc_end IS NULL OR utc_end BETWEEN 0 AND 4294967295),"
        "utc_observation_id TEXT, utc_offset_seconds REAL, utc_uncertainty_seconds REAL,"
        "utc_confidence TEXT CHECK (utc_confidence IN ('confirmed','approximate')) ,"
        "CHECK ((utc_start IS NULL AND utc_end IS NULL AND utc_observation_id IS NULL AND utc_offset_seconds IS NULL AND utc_uncertainty_seconds IS NULL AND utc_confidence IS NULL) OR "
        "(utc_start IS NOT NULL AND utc_end IS NOT NULL AND utc_observation_id IS NOT NULL AND utc_offset_seconds IS NOT NULL AND utc_uncertainty_seconds IS NOT NULL AND utc_confidence IS NOT NULL)),"
        "PRIMARY KEY (stage_id, range_ordinal), FOREIGN KEY (stage_id) REFERENCES ready_output_stage(stage_id) ON DELETE CASCADE, FOREIGN KEY (source_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_replay_proof ("
        "bundle_id TEXT PRIMARY KEY NOT NULL CHECK (length(bundle_id) = 64 AND lower(bundle_id) = bundle_id AND bundle_id NOT GLOB '*[^0-9a-f]*'),"
        "lifecycle TEXT NOT NULL CHECK (lifecycle IN ('staging','active')), stage_id TEXT NOT NULL, owner_token TEXT NOT NULL,"
        "record_count INTEGER NOT NULL CHECK (record_count BETWEEN 1 AND 4294967295),"
        "records_sha256 TEXT NOT NULL CHECK (length(records_sha256) = 64 AND lower(records_sha256) = records_sha256 AND records_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "manifest_sha256 TEXT NOT NULL CHECK (length(manifest_sha256) = 64 AND lower(manifest_sha256) = manifest_sha256 AND manifest_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "page_index BLOB NOT NULL CHECK (typeof(page_index) = 'blob' AND length(page_index) > 0),"
        "normalization_runs BLOB NOT NULL CHECK (typeof(normalization_runs) = 'blob' AND length(normalization_runs) > 0),"
        "immutable_metadata BLOB NOT NULL CHECK (typeof(immutable_metadata) = 'blob' AND length(immutable_metadata) > 0),"
        "proof_content_sha256 TEXT NOT NULL CHECK (length(proof_content_sha256) = 64 AND lower(proof_content_sha256) = proof_content_sha256 AND proof_content_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "format TEXT NOT NULL DEFAULT 'legacy-records-v1' CHECK (format IN ('legacy-records-v1','omi-audio-v2')),"
        "public_order BLOB CHECK (public_order IS NULL OR (typeof(public_order) = 'blob' AND length(public_order) = 8)),"
        "audio_sha256 TEXT CHECK (audio_sha256 IS NULL OR (length(audio_sha256) = 64 AND lower(audio_sha256) = audio_sha256 AND audio_sha256 NOT GLOB '*[^0-9a-f]*')),"
        "packet_count INTEGER CHECK (packet_count IS NULL OR packet_count >= 1),"
        "CHECK ((format = 'legacy-records-v1' AND public_order IS NULL AND audio_sha256 IS NULL AND packet_count IS NULL) OR "
        "(format = 'omi-audio-v2' AND public_order IS NOT NULL AND audio_sha256 IS NOT NULL AND packet_count IS NOT NULL))"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_replay_proof_page ("
        "bundle_id TEXT NOT NULL, page_ordinal INTEGER NOT NULL CHECK (page_ordinal BETWEEN 0 AND 4294967295),"
        "first_record_index INTEGER NOT NULL CHECK (first_record_index BETWEEN 0 AND 4294967295),"
        "record_count INTEGER NOT NULL CHECK (record_count BETWEEN 1 AND 128),"
        "hashes BLOB NOT NULL CHECK (typeof(hashes) = 'blob' AND length(hashes) = record_count * 32),"
        "page_sha256 BLOB NOT NULL CHECK (typeof(page_sha256) = 'blob' AND length(page_sha256) = 32),"
        "PRIMARY KEY (bundle_id, page_ordinal),"
        "FOREIGN KEY (bundle_id) REFERENCES ready_replay_proof(bundle_id) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_v2_output_stage ("
        "stage_id TEXT PRIMARY KEY NOT NULL CHECK (length(stage_id) = 64 AND lower(stage_id) = stage_id AND stage_id NOT GLOB '*[^0-9a-f]*'),"
        "group_identity TEXT NOT NULL UNIQUE, owned_path TEXT NOT NULL,"
        "stage_nonce BLOB NOT NULL CHECK (typeof(stage_nonce) = 'blob' AND length(stage_nonce) = 32),"
        "public_order BLOB NOT NULL CHECK (typeof(public_order) = 'blob' AND length(public_order) = 8),"
        "artifact_id TEXT NOT NULL UNIQUE CHECK (length(artifact_id) = 64 AND lower(artifact_id) = artifact_id AND artifact_id NOT GLOB '*[^0-9a-f]*'),"
        "config_sha256 TEXT NOT NULL CHECK (length(config_sha256) = 64 AND lower(config_sha256) = config_sha256 AND config_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "descriptor BLOB NOT NULL CHECK (typeof(descriptor) = 'blob' AND length(descriptor) > 0),"
        "descriptor_sha256 TEXT NOT NULL CHECK (length(descriptor_sha256) = 64 AND lower(descriptor_sha256) = descriptor_sha256 AND descriptor_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "expected_audio_sha256 TEXT NOT NULL CHECK (length(expected_audio_sha256) = 64 AND lower(expected_audio_sha256) = expected_audio_sha256 AND expected_audio_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "expected_manifest_sha256 TEXT NOT NULL CHECK (length(expected_manifest_sha256) = 64 AND lower(expected_manifest_sha256) = expected_manifest_sha256 AND expected_manifest_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "expected_physical_count INTEGER NOT NULL CHECK (expected_physical_count BETWEEN 1 AND 4294967295),"
        "expected_packet_count INTEGER NOT NULL CHECK (expected_packet_count >= 1),"
        "expected_page_count INTEGER NOT NULL CHECK (expected_page_count >= 1),"
        "expected_audio_bytes INTEGER NOT NULL CHECK (expected_audio_bytes >= 1),"
        "pending_overflow_size INTEGER CHECK (pending_overflow_size IS NULL OR pending_overflow_size BETWEEN 1 AND 160),"
        "owner_token TEXT NOT NULL, failure_reason TEXT CHECK (failure_reason IS NULL OR failure_reason = 'durability_io_error')"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE ready_v2_stage_range ("
        "stage_id TEXT NOT NULL, range_ordinal INTEGER NOT NULL CHECK (range_ordinal BETWEEN 0 AND 4294967295),"
        "source_id TEXT NOT NULL, start_ordinal INTEGER NOT NULL CHECK (start_ordinal BETWEEN 0 AND 4294967295),"
        "record_count INTEGER NOT NULL CHECK (record_count BETWEEN 1 AND 4294967295),"
        "sequence_start BLOB NOT NULL CHECK (typeof(sequence_start) = 'blob' AND length(sequence_start) = 8),"
        "next_sequence BLOB NOT NULL CHECK (typeof(next_sequence) = 'blob' AND length(next_sequence) = 8 AND next_sequence > sequence_start),"
        "raw_sha256 TEXT NOT NULL CHECK (length(raw_sha256) = 64 AND lower(raw_sha256) = raw_sha256 AND raw_sha256 NOT GLOB '*[^0-9a-f]*'),"
        "PRIMARY KEY (stage_id, range_ordinal),"
        "FOREIGN KEY (stage_id) REFERENCES ready_v2_output_stage(stage_id) ON DELETE CASCADE,"
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
)

V3_REPLAY_PROOF_DDL = _ddl(
    "CREATE TABLE ready_replay_proof ("
    "bundle_id TEXT PRIMARY KEY NOT NULL CHECK (length(bundle_id) = 64 AND lower(bundle_id) = bundle_id AND bundle_id NOT GLOB '*[^0-9a-f]*'),"
    "lifecycle TEXT NOT NULL CHECK (lifecycle IN ('staging','active')), stage_id TEXT NOT NULL, owner_token TEXT NOT NULL,"
    "record_count INTEGER NOT NULL CHECK (record_count BETWEEN 1 AND 4294967295),"
    "records_sha256 TEXT NOT NULL CHECK (length(records_sha256) = 64 AND lower(records_sha256) = records_sha256 AND records_sha256 NOT GLOB '*[^0-9a-f]*'),"
    "manifest_sha256 TEXT NOT NULL CHECK (length(manifest_sha256) = 64 AND lower(manifest_sha256) = manifest_sha256 AND manifest_sha256 NOT GLOB '*[^0-9a-f]*'),"
    "page_index BLOB NOT NULL CHECK (typeof(page_index) = 'blob' AND length(page_index) > 0),"
    "normalization_runs BLOB NOT NULL CHECK (typeof(normalization_runs) = 'blob' AND length(normalization_runs) > 0),"
    "immutable_metadata BLOB NOT NULL CHECK (typeof(immutable_metadata) = 'blob' AND length(immutable_metadata) > 0),"
    "proof_content_sha256 TEXT NOT NULL CHECK (length(proof_content_sha256) = 64 AND lower(proof_content_sha256) = proof_content_sha256 AND proof_content_sha256 NOT GLOB '*[^0-9a-f]*')"
    ") WITHOUT ROWID"
)

OBSERVATION_DDL = (
    _ddl(
        "CREATE TABLE capture_historical_custody ("
        "source_id TEXT PRIMARY KEY NOT NULL, prior_source_type TEXT NOT NULL, prior_lifecycle TEXT NOT NULL, "
        "prior_count INTEGER NOT NULL, prior_sha256 TEXT NOT NULL, "
        "prior_certified_count INTEGER, prior_coverage_digest TEXT, "
        "disposition TEXT NOT NULL CHECK (disposition IN ('pending','admitted')), "
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_read_leg ("
        "source_id TEXT NOT NULL, leg_generation INTEGER NOT NULL, "
        "read_start BLOB NOT NULL CHECK (typeof(read_start) = 'blob' AND length(read_start) = 8), "
        "read_count INTEGER NOT NULL CHECK (read_count BETWEEN 1 AND 4294967295), "
        "baseline_count INTEGER NOT NULL CHECK (baseline_count >= 0), "
        "verified_count INTEGER CHECK (verified_count IS NULL OR verified_count BETWEEN 0 AND 4294967295), "
        "verified_sha256 TEXT CHECK (verified_sha256 IS NULL OR (length(verified_sha256) = 64 "
        "AND lower(verified_sha256) = verified_sha256 AND verified_sha256 NOT GLOB '*[^0-9a-f]*')), "
        "received_bytes INTEGER CHECK (received_bytes IS NULL OR received_bytes >= 0), "
        "done_next BLOB CHECK (done_next IS NULL OR (typeof(done_next) = 'blob' AND length(done_next) = 8)), "
        "CHECK ((verified_count IS NULL AND verified_sha256 IS NULL) OR "
        "(verified_count IS NOT NULL AND verified_sha256 IS NOT NULL AND done_next IS NOT NULL AND received_bytes IS NOT NULL)), "
        "PRIMARY KEY (source_id, leg_generation), "
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_framing_incident ("
        "incident_id TEXT PRIMARY KEY NOT NULL, "
        "confirmed_frontier BLOB NOT NULL CHECK (typeof(confirmed_frontier) = 'blob' AND length(confirmed_frontier) = 8), "
        "status TEXT NOT NULL CHECK (status IN ('unresolved','settled')), "
        "confirmed_damage INTEGER NOT NULL CHECK (confirmed_damage IN (0,1)), "
        "conflict_candidate INTEGER NOT NULL DEFAULT 0 CHECK (conflict_candidate IN (0,1)), "
        "conflict_frontier BLOB CHECK (conflict_frontier IS NULL OR (typeof(conflict_frontier) = 'blob' AND length(conflict_frontier) = 8)), "
        "verified_conflict INTEGER NOT NULL DEFAULT 0 CHECK (verified_conflict IN (0,1)), "
        "settled_head BLOB CHECK (settled_head IS NULL OR (typeof(settled_head) = 'blob' AND length(settled_head) = 8)), "
        "settlement_reason TEXT, "
        "CHECK ((conflict_candidate = 0 AND conflict_frontier IS NULL AND verified_conflict = 0) OR "
        "(conflict_candidate = 1 AND conflict_frontier IS NOT NULL)), "
        "CHECK ((status = 'unresolved' AND settled_head IS NULL AND settlement_reason IS NULL) OR "
        "(status = 'settled' AND settled_head IS NOT NULL AND settlement_reason IS NOT NULL)), "
        "FOREIGN KEY (incident_id) REFERENCES capture_source(source_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_recovery_candidate ("
        "incident_id TEXT NOT NULL, source_id TEXT NOT NULL, leg_generation INTEGER NOT NULL, "
        "PRIMARY KEY (incident_id,source_id,leg_generation), "
        "FOREIGN KEY (incident_id) REFERENCES capture_framing_incident(incident_id), "
        "FOREIGN KEY (source_id,leg_generation) REFERENCES capture_read_leg(source_id,leg_generation) ON DELETE CASCADE"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_observation ("
        "source_id TEXT NOT NULL, incident_id TEXT NOT NULL, leg_generation INTEGER NOT NULL, "
        "read_start BLOB NOT NULL CHECK (typeof(read_start) = 'blob' AND length(read_start) = 8), "
        "read_count INTEGER NOT NULL CHECK (read_count BETWEEN 1 AND 4294967295), "
        "fault_offset INTEGER CHECK (fault_offset IS NULL OR fault_offset >= 0), "
        "conflict_frontier BLOB CHECK (conflict_frontier IS NULL OR (typeof(conflict_frontier) = 'blob' AND length(conflict_frontier) = 8)), "
        "prefix_record_count INTEGER NOT NULL CHECK (prefix_record_count >= 0), "
        "received_bytes INTEGER NOT NULL CHECK (received_bytes >= 0), "
        "tail BLOB NOT NULL CHECK (typeof(tail) = 'blob' AND length(tail) < 444), "
        "done INTEGER NOT NULL DEFAULT 0 CHECK (done IN (0,1)), "
        "PRIMARY KEY (source_id, leg_generation), "
        "FOREIGN KEY (source_id) REFERENCES capture_source(source_id), "
        "FOREIGN KEY (incident_id) REFERENCES capture_framing_incident(incident_id)"
        ") WITHOUT ROWID"
    ),
    _ddl(
        "CREATE TABLE capture_observation_chunk ("
        "source_id TEXT NOT NULL, leg_generation INTEGER NOT NULL, byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0), "
        "bytes BLOB NOT NULL CHECK (typeof(bytes) = 'blob' AND length(bytes) BETWEEN 1 AND 56832), "
        "PRIMARY KEY (source_id, leg_generation, byte_offset), "
        "FOREIGN KEY (source_id, leg_generation) REFERENCES capture_observation(source_id, leg_generation)"
        ") WITHOUT ROWID"
    ),
)

_V4_AUDIO_TABLES = _AUDIO_TABLES[:-6]
AUDIO_DDL = (*_V4_AUDIO_DDL, *OBSERVATION_DDL)

_V3_AUDIO_TABLES = _V4_AUDIO_TABLES[:-2]
_V3_AUDIO_DDL = (*_V4_AUDIO_DDL[:10], V3_REPLAY_PROOF_DDL, _V4_AUDIO_DDL[11])
_V2_AUDIO_TABLES = _V3_AUDIO_TABLES[:-2]
_V2_AUDIO_DDL = _V3_AUDIO_DDL[:-2]

_AUDIO_INDEXES = {
    "capture_record_mapping_revision_idx": (
        "CREATE INDEX capture_record_mapping_revision_idx ON capture_record (mapping_revision, source_id, ordinal)"
    ),
}


def install_audio_schema(connection: sqlite3.Connection) -> None:
    """Install or validate the current typed audio schema."""

    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    version = user_version(connection)
    if version != SCHEMA_VERSION:
        raise StateDBError("state database schema is unsupported")
    tables = {
        row_text(row, 0)
        for row in fetchall(connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))
        if not row_text(row, 0).startswith("sqlite_")
    }
    if "state" not in tables:
        raise StateDBError("state database table is unsupported")
    for table, ddl in zip(_AUDIO_TABLES, AUDIO_DDL, strict=True):
        if table not in tables:
            connection.execute(ddl)
    indexes = {
        row_text(row, 0) for row in fetchall(connection.execute("SELECT name FROM sqlite_master WHERE type = 'index'"))
    }
    for name, ddl in _AUDIO_INDEXES.items():
        if name not in indexes:
            connection.execute(ddl)
    connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    validate_audio_schema(connection)


def install_replay_proof_schema_for_upgrade(connection: sqlite3.Connection) -> None:
    """Extend one validated v2 transaction without committing its migration."""

    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    if user_version(connection) != LEGACY_SCHEMA_VERSION:
        raise StateDBError("state database schema is not eligible for proof migration")
    validate_state_schema(connection)
    validate_audio_schema(connection, version=LEGACY_SCHEMA_VERSION)
    for ddl in _V3_AUDIO_DDL[-2:]:
        connection.execute(ddl)


def install_public_audio_v2_schema_for_upgrade(connection: sqlite3.Connection) -> None:
    """Extend one validated v3 transaction without committing its migration."""

    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    if user_version(connection) != PREVIOUS_SCHEMA_VERSION:
        raise StateDBError("state database schema is not eligible for public audio v2 migration")
    validate_state_schema(connection)
    validate_audio_schema(connection, version=PREVIOUS_SCHEMA_VERSION)
    _upgrade_replay_proof_root(connection)
    for ddl in _V4_AUDIO_DDL[-2:]:
        connection.execute(ddl)


def _upgrade_replay_proof_root(connection: sqlite3.Connection) -> None:
    """Rebuild the proof root as a tagged union while retaining shared proof pages."""

    connection.execute(
        "CREATE TEMP TABLE replay_root_backup AS SELECT bundle_id,lifecycle,stage_id,owner_token,record_count,"
        "records_sha256,manifest_sha256,page_index,normalization_runs,immutable_metadata,proof_content_sha256 "
        "FROM ready_replay_proof"
    )
    connection.execute(
        "CREATE TEMP TABLE replay_page_backup AS SELECT bundle_id,page_ordinal,first_record_index,record_count,"
        "hashes,page_sha256 FROM ready_replay_proof_page"
    )
    connection.execute("DROP TABLE ready_replay_proof_page")
    connection.execute("DROP TABLE ready_replay_proof")
    connection.execute(AUDIO_DDL[10])
    connection.execute(
        "INSERT INTO ready_replay_proof(bundle_id,lifecycle,stage_id,owner_token,record_count,records_sha256,"
        "manifest_sha256,page_index,normalization_runs,immutable_metadata,proof_content_sha256) "
        "SELECT bundle_id,lifecycle,stage_id,owner_token,record_count,records_sha256,manifest_sha256,page_index,"
        "normalization_runs,immutable_metadata,proof_content_sha256 FROM replay_root_backup"
    )
    connection.execute(AUDIO_DDL[11])
    connection.execute(
        "INSERT INTO ready_replay_proof_page(bundle_id,page_ordinal,first_record_index,record_count,hashes,page_sha256) "
        "SELECT bundle_id,page_ordinal,first_record_index,record_count,hashes,page_sha256 FROM replay_page_backup"
    )
    connection.execute("DROP TABLE replay_page_backup")
    connection.execute("DROP TABLE replay_root_backup")


def validate_audio_schema(connection: sqlite3.Connection, *, version: int = SCHEMA_VERSION) -> None:
    """Validate that typed audio tables and projection indexes match the expected schema version."""

    schemas: dict[int, tuple[tuple[str, ...], tuple[str, ...]]] = {
        LEGACY_SCHEMA_VERSION: (_V2_AUDIO_TABLES, _V2_AUDIO_DDL),
        PREVIOUS_SCHEMA_VERSION: (_V3_AUDIO_TABLES, _V3_AUDIO_DDL),
        V4_SCHEMA_VERSION: (_V4_AUDIO_TABLES, _V4_AUDIO_DDL),
        SCHEMA_VERSION: (_AUDIO_TABLES, AUDIO_DDL),
    }
    if version not in schemas:
        raise StateDBError("state database typed schema version is unsupported")
    tables, ddl_statements = schemas[version]
    rows = fetchall(connection.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table'"))
    user_tables = {row_text(row, "name") for row in rows if not row_text(row, "name").startswith("sqlite_")}
    expected_tables = {"state", *tables}
    if user_tables != expected_tables:
        raise StateDBError("state database typed schema has unexpected tables")
    statements = {row_text(row, "name"): row_text(row, "sql") for row in rows if row_text(row, "name") in tables}
    if set(statements) != set(tables):
        raise StateDBError("state database typed schema is incomplete")
    for table, ddl in zip(tables, ddl_statements, strict=True):
        if _normalize_sql(statements[table]) != _normalize_sql(ddl):
            raise StateDBError("state database typed table is unsupported")
    for name, ddl in _AUDIO_INDEXES.items():
        row = fetchone(connection.execute("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?", (name,)))
        if row is None or _normalize_sql(row_text(row, 0)) != _normalize_sql(ddl):
            raise StateDBError("state database typed projection index is unsupported")


def _normalize_sql(statement: str) -> str:
    return " ".join(statement.split()).lower()
