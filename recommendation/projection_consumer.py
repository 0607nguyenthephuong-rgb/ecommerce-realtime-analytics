"""Idempotent Kafka to PostgreSQL projection with DB-first offset commit."""
import json
import logging
import os
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.types.json import Jsonb


LOG = logging.getLogger(__name__)
TOPICS = ("ecommerce.reco.session_snapshots", "ecommerce.reco.trending_snapshots")


def project_message(cursor, topic, value, active_epoch):
    """Apply an absolute snapshot; replaying it changes no counters."""
    epoch = int(value["epoch"])
    if epoch < active_epoch:
        return
    if epoch > active_epoch:
        raise ValueError(f"stream epoch {epoch} differs from active epoch {active_epoch}")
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


def consume(bootstrap, dsn, group="ecommerce-reco-projection", poll_seconds=1.0):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "isolation.level": "read_committed"})
    consumer.subscribe(list(TOPICS))
    try:
        with psycopg.connect(dsn) as connection:
            while True:
                message = consumer.poll(poll_seconds)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                payload = json.loads(message.value())
                with connection.transaction():
                    with connection.cursor() as cursor:
                        cursor.execute("SELECT stream_epoch FROM reco_control WHERE singleton=true FOR SHARE")
                        epoch = cursor.fetchone()[0]
                        cursor.execute("""SELECT next_offset FROM reco_projection_offsets
                            WHERE consumer_group=%s AND topic=%s AND partition=%s FOR UPDATE""",
                            (group, message.topic(), message.partition()))
                        row = cursor.fetchone()
                        commit_offset = max(row[0], message.offset()+1) if row else message.offset()+1
                        if row is None or row[0] <= message.offset():
                            project_message(cursor, message.topic(), payload, epoch)
                            cursor.execute("""INSERT INTO reco_projection_offsets
                                (consumer_group,topic,partition,next_offset)
                                VALUES (%s,%s,%s,%s)
                                ON CONFLICT(consumer_group,topic,partition)
                                DO UPDATE SET next_offset=excluded.next_offset,updated_at=now()""",
                                (group, message.topic(), message.partition(), message.offset()+1))
                consumer.commit(offsets=[TopicPartition(message.topic(), message.partition(),
                                                        commit_offset)], asynchronous=False)
    finally:
        consumer.close()
