"""Maintain SQL drafts without modifying the workflow's published artifacts."""

from hashlib import sha256

from platform_app import store


FIELDS = """revision,source_revision,source_sha256,sha256,reason,actor,created_at"""
MAX_BYTES = 512 * 1024


def file_revisions(artifact_id, offset=0):
    with store.connect() as db:
        rows = db.execute(f"""
            SELECT {FIELDS} FROM sql_draft_revision WHERE artifact_id=%s
            ORDER BY revision DESC LIMIT 41 OFFSET %s
        """, (artifact_id, offset)).fetchall()
    return {"items": rows[:40], "has_more": len(rows) > 40}


def read(artifact_id, revision):
    with store.connect() as db:
        return db.execute(f"""
            SELECT {FIELDS},sql_text FROM sql_draft_revision WHERE artifact_id=%s AND revision=%s
        """, (artifact_id, revision)).fetchone()


def save(artifact, actor, request_key, sql, reason, expected_revision, source_revision):
    data = sql.encode("utf-8")
    if not sql.strip() or "\0" in sql or len(data) > MAX_BYTES:
        raise ValueError("SQL 草稿不能为空，且大小须在 512 KB 以内")
    checksum = sha256(data).hexdigest()
    artifact_id = artifact["id"]
    with store.connect() as db:
        db.execute("SELECT id FROM artifact WHERE id=%s FOR UPDATE", (artifact_id,))
        existing = db.execute(f"""
            SELECT {FIELDS},sql_text FROM sql_draft_revision WHERE artifact_id=%s AND request_key=%s
        """, (artifact_id, request_key)).fetchone()
        if existing:
            if (existing["sha256"], existing["reason"], existing["source_revision"], existing["revision"] - 1) != (
                    checksum, reason, source_revision, expected_revision):
                raise ValueError("该请求编号已用于其他 SQL 内容或版本")
            return existing
        current = db.execute("""
            SELECT revision FROM sql_draft_revision WHERE artifact_id=%s ORDER BY revision DESC LIMIT 1
        """, (artifact_id,)).fetchone()
        head = current["revision"] if current else 0
        if head != expected_revision:
            raise ValueError("有其他会话保存了新版本，请先刷新脚本")
        source_hash = artifact["sha256"]
        if source_revision is not None:
            source = db.execute("""
                SELECT sha256 FROM sql_draft_revision WHERE artifact_id=%s AND revision=%s
            """, (artifact_id, source_revision)).fetchone()
            if not source:
                raise ValueError("派生所用的 SQL 草稿不存在")
            source_hash = source["sha256"]
        return db.execute(f"""
            INSERT INTO sql_draft_revision (artifact_id,revision,request_key,source_revision,source_sha256,
                                            sql_text,sha256,reason,actor)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            RETURNING {FIELDS},sql_text
        """, (artifact_id, head + 1, request_key, source_revision, source_hash, sql, checksum, reason, actor)).fetchone()
