import asyncio
import uuid

from crowdmail.database.crud import (
    acquire_list_for_processing,
    batch_insert_activities,
    mark_list_processed,
    release_list,
    update_processed_heads,
)
from crowdmail.enums import IntegrationResultState, IntegrationResultType, ListState
from crowdmail.errors import CommandExecutionError, ParseProcessError
from crowdmail.logger import logger
from crowdmail.models.list import MailingList
from crowdmail.services.mirror.mirror_service import (
    discover_shards,
    ensure_mirror,
    new_commits,
    read_email,
    shard_index,
)
from crowdmail.services.parse.parse_process import parse_email_with_time_limit
from crowdmail.services.queue import queue_service
from crowdmail.settings import (
    ACTIVITY_FLUSH_BATCH_SIZE,
    DEFAULT_TENANT_ID,
    PARSE_TIMEOUT_SECONDS,
    WORKER_ERROR_BACKOFF_SEC,
    WORKER_POLLING_INTERVAL_SEC,
)

_shutdown_event = asyncio.Event()


async def run_worker():
    """Worker loop that mirrors, parses and emits activities for mailing lists"""
    logger.info("Starting mailing list worker")
    try:
        logger.info("Starting list worker loop...")
        while not _shutdown_event.is_set():
            try:
                await _process_lists()
                await asyncio.sleep(WORKER_POLLING_INTERVAL_SEC)
            except Exception as e:
                logger.error("Worker error: {}", e)
                await asyncio.sleep(WORKER_ERROR_BACKOFF_SEC)
        logger.info("Worker loop completed")
    finally:
        await queue_service.shutdown()
        logger.info("Worker processing loop completed")


async def shutdown_worker():
    logger.info("Shutting down list worker")
    _shutdown_event.set()


async def _process_lists():
    mailing_list = None
    marked = False
    try:
        mailing_list = await acquire_list_for_processing()
        if not mailing_list:
            logger.debug("No mailing lists to process")
            return
        await _process_single_list(mailing_list)
        marked = True
    except Exception as e:
        logger.error(f"Failed to process mailing list {mailing_list} with error {e}")
    finally:
        if mailing_list and marked:
            logger.info(f"releasing list: {mailing_list.source_url}")
            await release_list(mailing_list.id)
            logger.info(f"List {mailing_list.source_url} released!")
        elif mailing_list:
            # mark_list_processed itself failed (retries exhausted): leave
            # lockedAt set rather than releasing into an unmarked state.
            # Stuck-reclaim already handles non-null stale lockedAt, so this
            # list recovers on its own once the stale timeout passes instead
            # of getting stranded with lockedAt=NULL, which no acquire query
            # selects.
            logger.error(
                f"Leaving list {mailing_list.source_url} locked after failing to "
                "persist its processed state; stuck-reclaim will recover it"
            )


async def _process_single_list(mailing_list: MailingList):
    logger.info("Processing mailing list: {}", mailing_list.source_url)
    state = ListState.FAILED

    try:
        list_dir = await ensure_mirror(mailing_list.id, mailing_list.name, mailing_list.source_url)
        heads = dict(mailing_list.last_processed_heads)
        dirty_heads = {}
        activities_db = []
        activities_kafka = []
        had_shard_read_failure = False

        for shard_path in discover_shards(list_dir):
            shard = shard_index(shard_path)
            commit_ids = await new_commits(shard_path, heads.get(shard))
            for git_id in commit_ids:
                # A git-read failure is operational/transient (disk hiccup, corrupt
                # mirror) — stop this shard without advancing past git_id so it's
                # retried next run, instead of checkpointing a message we never
                # actually read. A parse failure is content-level and permanent
                # (malformed message), so that case still advances the head below.
                try:
                    message, blob_id = await asyncio.to_thread(read_email, shard_path, git_id)
                except CommandExecutionError as e:
                    logger.error(
                        "Stopping shard {} for retry after git-read failure on commit {}: {}",
                        shard_path,
                        git_id,
                        repr(e),
                    )
                    # No exception propagates from a per-shard break, so without this
                    # flag the outer loop finishes normally and the list gets marked
                    # COMPLETED — making the next poll wait the long completed
                    # interval instead of the short failed-retry interval.
                    had_shard_read_failure = True
                    break

                parsed = None
                try:
                    parsed = await parse_email_with_time_limit(
                        message,
                        mailing_list.source_url,
                        mailing_list.name,
                        git_id,
                        blob_id,
                        mailing_list.segment_id,
                        mailing_list.integration_id,
                        timeout_sec=PARSE_TIMEOUT_SECONDS,
                    )
                except ParseProcessError as e:
                    logger.error(
                        "Stopping shard {} for retry after parse process failure on commit {}: {}",
                        shard_path,
                        git_id,
                        repr(e),
                    )
                    had_shard_read_failure = True
                    break
                except Exception as e:
                    logger.error(
                        "Skipping unparseable commit {} in shard {}: {}",
                        git_id,
                        shard_path,
                        repr(e),
                    )
                heads[shard] = git_id
                dirty_heads[shard] = git_id
                if parsed is None:
                    continue
                activity_data = parsed["activityData"]
                if not activity_data["timestamp"]:
                    logger.warning(
                        "Skipping message {} with no parseable Date header",
                        activity_data["sourceId"],
                    )
                    continue
                activity_data["segmentId"] = mailing_list.segment_id

                # Deterministic (not random) so a retried batch after a crash or a
                # Kafka-send failure re-inserts the exact same row instead of a
                # duplicate, per commit id which is stable across retries.
                result_id = str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"{mailing_list.integration_id}:{shard}:{git_id}",
                    )
                )
                # data_sink_worker's PROCESS_INTEGRATION_RESULT path resolves the segment
                # from this top-level field (falling back to the integration's own segment
                # otherwise) — not from activity_data.segmentId nested one level deeper.
                # One integration can own lists onboarded into different segments, so this
                # must be set explicitly per result.
                data_dict = {
                    "type": IntegrationResultType.ACTIVITY,
                    "segmentId": mailing_list.segment_id,
                    "data": activity_data,
                }
                activities_db.append(
                    (
                        result_id,
                        IntegrationResultState.PENDING,
                        data_dict,
                        DEFAULT_TENANT_ID,
                        mailing_list.integration_id,
                    )
                )
                activities_kafka.append(
                    queue_service.build_activity_kafka_message(
                        mailing_list.segment_id, mailing_list.integration_id, result_id
                    )
                )

                if len(activities_db) >= ACTIVITY_FLUSH_BATCH_SIZE:
                    await batch_insert_activities(activities_db)
                    await queue_service.send_batch_activities(activities_kafka)
                    await update_processed_heads(mailing_list.id, dirty_heads)
                    dirty_heads = {}
                    activities_db = []
                    activities_kafka = []

        if activities_db:
            await batch_insert_activities(activities_db)
            await queue_service.send_batch_activities(activities_kafka)

        if dirty_heads:
            await update_processed_heads(mailing_list.id, dirty_heads)
        state = ListState.FAILED if had_shard_read_failure else ListState.COMPLETED
    except Exception as e:
        logger.error(f"Processing failed for list {mailing_list.source_url}: {repr(e)}")
        state = ListState.FAILED
    finally:
        logger.info(f"Updating list {mailing_list.source_url} state to {state}")
        await mark_list_processed(mailing_list.id, state)

    logger.info("Completed processing mailing list: {}", mailing_list.source_url)
