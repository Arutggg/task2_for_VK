"""
Feature Store: offline (Iceberg) → online (Redis).
1) пересчитать offline-таблицу iceberg.features.user_daily (SQL из sql/features_offline.sql - тот же код для обучения);
2) взять последнюю версию признаков по каждому пользователю и положить в Redis (hash features:user:<id>).
Инференс читает Redis, обучение - Iceberg; определение признака одно → нет training/serving skew.
"""
import json, pathlib, redis, trino

conn = trino.dbapi.connect(host="trino", port=8080, user="features", catalog="iceberg")
cur = conn.cursor()
sql_text = pathlib.Path("/app/features_offline.sql").read_text()
for stmt in sql_text.split(";"):
    stmt = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
    if stmt:
        cur.execute(stmt); cur.fetchall()

cur.execute("""
SELECT user_id, day, feature_ts, events_cnt, purchases_cnt, revenue_sum, cart_rate, city, segment, status
FROM (SELECT *, row_number() OVER (PARTITION BY user_id ORDER BY day DESC) rn FROM iceberg.features.user_daily)
WHERE rn = 1
""")
cols = [d[0] for d in cur.description]
r = redis.Redis(host="redis", port=6379, decode_responses=True)
n = 0
for row in cur.fetchall():
    rec = {k: ("" if v is None else str(v)) for k, v in zip(cols, row)}
    r.hset(f"features:user:{rec['user_id']}", mapping=rec)
    n += 1
print(f"materialized {n} users to Redis")
print("example online lookup:", json.dumps(r.hgetall("features:user:1"), ensure_ascii=False))
