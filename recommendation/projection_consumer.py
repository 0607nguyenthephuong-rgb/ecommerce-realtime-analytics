"""Idempotent Kafka to PostgreSQL projection with DB-first offset commit."""
import json
import logging
import os
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.types.json import Jsonb


LOG = logging.getLogger(__name__)
TOPICS = ("ecommerce.reco.session_snapshots", "ecommerce.reco.trending_snapshots")
RETRY_SECONDS = float(os.environ.get("RECO_PROJECTION_RETRY_SECONDS", "5"))


class EpochAhead(Exception):
    """The stream is ahead of reco_control.stream_epoch; wait for the epoch bump."""


class PoisonMessage(Exception):
    """The message can never be applied (not JSON, missing fields); skip it."""


def project_message(cursor, topic, value, active_epoch):
    """Apply an absolute snapshot; replaying it changes no counters."""
    epoch = int(value["epoch"])
    if epoch < active_epoch:
        return
    if epoch > active_epoch:
        raise EpochAhead(f"stream epoch {epoch} is ahead of active epoch {active_epoch}")
    revision = int(value["revision"])
    if topic == TOPICS[0]:
        user_id = int(value["user_id"])
        session_key = str(value["session_key"])
        if value.get("status") == "tombstone":
            cursor.execute("""DELETE FROM reco_rt_session WHERE user_id=%s
                AND session_key=%s AND epoch=%s AND revision<=%s""",
                (user_id, session_key, epoch, revision))
            return
        last_event_time = datetime.fromisoformat(value["last_event_time"].replace("Z", "+00:00"))
        cursor.execute("""INSERT INTO reco_rt_session
            (user_id,session_key,epoch,revision,last_event_time,payload,source_offsets)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(user_id) DO UPDATE SET
              session_key=excluded.session_key, epoch=excluded.epoch,
              revision=excluded.revision, last_event_time=excluded.last_event_time,
              payload=excluded.payload, source_offsets=excluded.source_offsets,
              published_at=now()
            WHERE (excluded.epoch > reco_rt_session.epoch)
               OR (excluded.epoch = reco_rt_session.epoch AND
                   ((excluded.session_key = reco_rt_session.session_key AND
                     excluded.revision > reco_rt_session.revision) OR
                    (excluded.session_key <> reco_rt_session.session_key AND
                     excluded.last_event_time >= reco_rt_session.last_event_time AND
                     excluded.revision > reco_rt_session.revision)))""",
            (user_id, session_key, epoch, revision, last_event_time,
             Jsonb(value["payload"]), Jsonb(value.get("source_offsets", {}))))
    elif topic == TOPICS[1]:
        scope_type = str(value["scope_type"])
        scope_key = str(value["scope_key"])
        window_end = datetime.fromisoformat(value["window_end"].replace("Z", "+00:00"))
        cursor.execute("""INSERT INTO reco_rt_trending_versions
            (scope_type,scope_key,epoch,revision,window_end) VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT(scope_type,scope_key) DO UPDATE SET
              epoch=excluded.epoch, revision=excluded.revision,
              window_end=excluded.window_end
            WHERE excluded.epoch > reco_rt_trending_versions.epoch
               OR (excluded.epoch = reco_rt_trending_versions.epoch AND
                   excluded.revision > reco_rt_trending_versions.revision)
            RETURNING revision""", (scope_type, scope_key, epoch, revision, window_end))
        if cursor.fetchone() is None:
            return
        cursor.execute("DELETE FROM reco_rt_trending WHERE scope_type=%s AND scope_key=%s",
                       (scope_type, scope_key))
        rows = [(scope_type, scope_key, int(item["product_id"]), rank,
                 float(item["score"]), revision)
                for rank, item in enumerate(value.get("items", []), 1)]
        if rows:
            cursor.executemany("""INSERT INTO reco_rt_trending
                (scope_type,scope_key,product_id,rank,score,revision)
                VALUES (%s,%s,%s,%s,%s,%s)""", rows)
    else:
        raise ValueError(f"unknown projection topic {topic}")


def apply_message(connection, group, topic, partition, offset, payload):
    """Project one message and its offset in one transaction; returns the offset to commit in Kafka."""
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute("SELECT stream_epoch FROM reco_control WHERE singleton=true FOR SHARE")
            epoch = cursor.fetchone()[0]
            cursor.execute("""SELECT next_offset FROM reco_projection_offsets
                WHERE consumer_group=%s AND topic=%s AND partition=%s FOR UPDATE""",
                (group, topic, partition))
            row = cursor.fetchone()
            commit_offset = max(row[0], offset + 1) if row else offset + 1
            if row is None or row[0] <= offset:
                try:
                    with connection.transaction():  # savepoint: a bad payload must not poison the offset row
                        project_message(cursor, topic, payload, epoch)
                except (KeyError, TypeError, ValueError, AttributeError, psycopg.errors.DataError) as error:
                    raise PoisonMessage(str(error)) from error
                cursor.execute("""INSERT INTO reco_projection_offsets
                    (consumer_group,topic,partition,next_offset)
                    VALUES (%s,%s,%s,%s)
                    ON CONFLICT(consumer_group,topic,partition)
                    DO UPDATE SET next_offset=excluded.next_offset,updated_at=now()""",
                    (group, topic, partition, offset + 1))
    return commit_offset


def consume(bootstrap, dsn, group="ecommerce-reco-projection", poll_seconds=1.0):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "isolation.level": "read_committed"})
    consumer.subscribe(list(TOPICS))
    connection = None
    try:
        while True:
            message = consumer.poll(poll_seconds)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            topic, partition, offset = message.topic(), message.partition(), message.offset()
            try:
                payload = json.loads(message.value())
                if not isinstance(payload, dict):
                    raise ValueError("payload is not an object")
            except (TypeError, ValueError) as error:
                LOG.warning("skipping unreadable message %s[%s]@%s: %s", topic, partition, offset, error)
                consumer.commit(offsets=[TopicPartition(topic, partition, offset + 1)],
                                asynchronous=False)
                continue
            while True:  # retry this message until it is applied or recognised as poison
                try:
                    if connection is None or connection.closed:
                        connection = psycopg.connect(dsn)
                    commit_offset = apply_message(connection, group, topic, partition, offset, payload)
                    break
                except PoisonMessage as error:
                    LOG.warning("skipping invalid message %s[%s]@%s: %s", topic, partition, offset, error)
                    commit_offset = offset + 1
                    break
                except EpochAhead as error:
                    LOG.warning("%s; waiting %.0fs", error, RETRY_SECONDS)
                    time.sleep(RETRY_SECONDS)
                except psycopg.Error as error:
                    LOG.warning("database error, reconnecting in %.0fs: %s", RETRY_SECONDS, error)
                    if connection is not None:
                        try:
                            connection.close()
                        except psycopg.Error:
                            pass
                    connection = None
                    time.sleep(RETRY_SECONDS)
            consumer.commit(offsets=[TopicPartition(topic, partition, commit_offset)],
                            asynchronous=False)
    finally:
        consumer.close()
        if connection is not None and not connection.closed:
            connection.close()
