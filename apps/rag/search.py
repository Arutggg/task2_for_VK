"""
RAG, стадии 4–5: гибридный поиск (dense + BM25, слияние RRF) → контекст для LLM.
Генерацию (сам вызов LLM) не делаем - задача DE подготовить данные и контекст; печатаем готовый промпт.
Мини-оценка качества: hit@3 на наборе «вопрос → ожидаемый документ».
"""
from qdrant_client import QdrantClient, models
from fastembed import TextEmbedding, SparseTextEmbedding
from ingest import COL, DENSE

dense = TextEmbedding(DENSE)
sparse = SparseTextEmbedding("Qdrant/bm25", language="russian")
q = QdrantClient(host="qdrant", port=6333)

def hybrid(question, k=3):
    d = next(dense.embed([question])).tolist()
    s = next(sparse.embed([question]))
    return q.query_points(COL, limit=k, with_payload=True,
        prefetch=[models.Prefetch(query=d, using="dense", limit=10),
                  models.Prefetch(query=models.SparseVector(indices=s.indices.tolist(), values=s.values.tolist()),
                                  using="bm25", limit=10)],
        query=models.FusionQuery(fusion=models.Fusion.RRF)).points

GOLD = [
    ("За сколько дней подавать заявление на отпуск?", "instrukciya_otpusk.md"),
    ("Когда вернут деньги на карту после возврата товара?", "reglament_vozvrat.md"),
    ("Куда сообщить о фишинговом письме?", "policy_bezopasnost.md"),
    ("Можно ли вернуть лекарства?", "reglament_vozvrat.md"),
    ("Какой длины должен быть пароль?", "policy_bezopasnost.md"),
    ("Когда выплачивают отпускные?", "instrukciya_otpusk.md"),
]

hits = 0
for question, expected in GOLD:
    res = hybrid(question)
    ok = expected in [r.payload["doc"] for r in res]
    hits += ok
    print(f"[{'OK' if ok else 'MISS'}] {question} -> {res[0].payload['doc']} / {res[0].payload['section']}")
print(f"hit@3 = {hits}/{len(GOLD)} = {hits/len(GOLD):.2f}")

question = "Сколько дней на возврат товара и как вернут деньги?"
ctx = "\n".join(f"[{r.payload['doc']} §{r.payload['section']}] {r.payload['text']}" for r in hybrid(question))
print("\n--- prompt для LLM ---\nОтветь только по контексту, укажи источник.\nКонтекст:\n" + ctx + f"\nВопрос: {question}")
