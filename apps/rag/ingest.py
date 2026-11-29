"""
RAG, стадии 1–3: ingestion → chunking → embedding (+ запись в векторную БД).
- ingestion: читаем .md (в проде - PDF/DOCX через парсер: unstructured / pdfplumber / docx2txt);
- chunking: по разделам заголовков (смысловые границы), длинные разделы режем окном ~600 символов с перекрытием 100;
- embedding: dense - multilingual MiniLM (384), sparse - BM25 для полнотекстовой части гибридного поиска;
- Qdrant: коллекция с dense (HNSW, cosine) и sparse векторами; в payload - метаданные для фильтров и цитирования.
Идемпотентность: id чанка = hash(документ + текст) → повторный ingestion не плодит дубли, изменённый чанк заменяется.
"""
import hashlib, pathlib, re, uuid
from qdrant_client import QdrantClient, models
from fastembed import TextEmbedding, SparseTextEmbedding

COL = "docs"
DENSE = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"

def chunks(path: pathlib.Path, size=600, overlap=100):
    text = path.read_text(encoding="utf-8")
    title = text.splitlines()[0].lstrip("# ").strip()
    for sec in re.split(r"\n(?=## )", text):
        lines = sec.strip().splitlines()
        if not lines or lines[0].startswith("# "):
            lines = lines[1:]
        if not lines:
            continue
        head = lines[0].lstrip("# ").strip()
        body = " ".join(l.strip() for l in lines[1:] if l.strip())
        for i in range(0, max(len(body), 1), size - overlap):
            yield {"doc": path.name, "title": title, "section": head,
                   "text": f"{title}. {head}. {body[i:i + size]}"}

def main():
    items = [c for p in sorted(pathlib.Path("docs").glob("*.md")) for c in chunks(p)]
    dense = TextEmbedding(DENSE)
    sparse = SparseTextEmbedding("Qdrant/bm25", language="russian")
    dv = list(dense.embed([c["text"] for c in items]))
    sv = list(sparse.embed([c["text"] for c in items]))

    q = QdrantClient(host="qdrant", port=6333)
    if not q.collection_exists(COL):
        q.create_collection(COL,
            vectors_config={"dense": models.VectorParams(size=384, distance=models.Distance.COSINE,
                                                         hnsw_config=models.HnswConfigDiff(m=16, ef_construct=100))},
            sparse_vectors_config={"bm25": models.SparseVectorParams(modifier=models.Modifier.IDF)})
        q.create_payload_index(COL, "doc", models.PayloadSchemaType.KEYWORD)
    points = []
    for c, d, s in zip(items, dv, sv):
        pid = str(uuid.UUID(hashlib.md5((c["doc"] + c["text"]).encode()).hexdigest()))
        points.append(models.PointStruct(id=pid, payload=c, vector={
            "dense": d.tolist(), "bm25": models.SparseVector(indices=s.indices.tolist(), values=s.values.tolist())}))
    q.upsert(COL, points)
    print(f"ingested {len(points)} chunks from {len({c['doc'] for c in items})} docs into Qdrant")

if __name__ == "__main__":
    main()
