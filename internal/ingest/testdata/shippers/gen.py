#!/usr/bin/env python3
# Writes app.log: 1,000 application log lines of the kinds a shipper
# reads from a container's stdout, half plain text and half JSON.
import json, random
random.seed(394)
plain = [
    lambda i: f"GET /api/v1/users/{i} 200 12ms",
    lambda i: f"connection to db-{i%7}.internal:5432 refused, retrying in {i%30}s",
    lambda i: f'user "alice{i}" logged in from 10.0.{i%255}.{(i*7)%255}',
    lambda i: f"C:\\Program Files\\App\\logs\\run-{i}.txt not found",
    lambda i: f"col1\tcol2\t{i}\tdone",
    lambda i: f"caf\u00e9 order {i} \u2713 pr\u00eat \u00e0 livrer \U0001F680",
    lambda i: f"request <id={i}> took 3ms & returned https://example.com/a/b?x={i}",
    lambda i: f'payload={{"k":{i},"path":"/tmp/x"}} accepted',
    lambda i: f"worker {i} heartbeat ok",
    lambda i: f"E{i:04d} regexp \\d+\\.\\d+ did not match 'value'",
]
structured = [
    lambda i: {"level": "info", "msg": f"served request {i}", "status": 200, "path": f"/items/{i}"},
    lambda i: {"level": "error", "msg": f"panic: nil pointer\n\tat main.go:{i}\n\tat run.go:12", "code": i},
    lambda i: {"level": "warn", "msg": f'slow query "SELECT * FROM t WHERE id = {i}"', "ms": 1200 + i},
    lambda i: {"level": "debug", "msg": f"\u65e5\u672c\u8a9e\u306e\u30ed\u30b0 {i}", "user": {"id": i, "name": "jos\u00e9"}},
    lambda i: {"level": "info", "msg": f"file C:\\data\\{i}.bin synced", "bytes": i * 1024},
]
with open("app.log", "w", encoding="utf-8") as f:
    for i in range(1000):
        if i % 2 == 0:
            f.write(random.choice(plain)(i) + "\n")
        else:
            f.write(json.dumps(random.choice(structured)(i), ensure_ascii=False) + "\n")
