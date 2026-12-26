"""Materialize a reviewed workspace query in an isolated DuckDB database."""

from functools import lru_cache
from threading import Timer
from uuid import uuid4

import duckdb

from platform_app import contract_runner as runner, reconciliation


def file_version(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@lru_cache(maxsize=128)
def verified_digest(path, version):
    checksum = runner.file_sha256(path)
    if file_version(path) != version:
        raise ValueError("发布文件在校验期间发生变化")
    return checksum


def verify_publication(path, expected):
    wal = path.with_name(path.name + ".wal")
    if wal.exists():
        raise ValueError("发布文件存在未提交到主文件的写入")
    version = file_version(path)
    checksum = verified_digest(path, version)
    if checksum != expected or wal.exists() or file_version(path) != version:
        raise ValueError("发布文件与审批记录的校验值不一致")


def materialize(source, right, contract, report, destination):
    alias = runner.identifier("release_" + uuid4().hex)
    target = f'{alias}."main"."result"'
    sql = report["sql"].strip().removesuffix(";")
    with reconciliation.open_sources(source, right, output=destination) as (db, _):
        timeout = Timer(90, db.interrupt)
        timeout.start()
        try:
            db.execute(f"ATTACH {runner.sql_literal(str(destination))} AS {alias} (READ_WRITE)")
            db.execute(f"CREATE TABLE {target} AS {sql}")
            query = f"SELECT * FROM {target}"
            if isinstance(contract, reconciliation.ReconciliationContract):
                checks = reconciliation.count_differences(db, query, contract)
                if contract.group_gate:
                    groups = reconciliation.check_group_gate(db, query, contract.group_gate)
                    checks["group_gate"] = groups
                    checks["passed"] = checks["passed"] and groups["failed_groups"] == 0
                expected = report["reconciliation"]
                rows = sum(checks["counts"].values())
            else:
                checks = runner.check_projection(db, contract, query)
                expected = report["checks"]
                rows = checks["rows"]
            if not checks["passed"] or checks != expected:
                raise ValueError("发布结果与审批时的质量检查不一致，请重新提交")
            db.execute(f"DETACH {alias}")
            return rows
        except duckdb.InterruptException as exc:
            raise ValueError("数据发布超过 90 秒，审批仍待处理") from exc
        finally:
            timeout.cancel()
            timeout.join()
