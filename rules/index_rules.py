"""Split the FIA Sporting Regulations (PDF) into articles and store them in ChromaDB. Run once."""
import re
from hashlib import sha1
from pathlib import Path

import chromadb
from pypdf import PdfReader

RULES_DIR = Path(__file__).resolve().parent
PDF_FILES = [
    (2025, "fia_2025_formula_1_sporting_regulations_-_issue_1_-_2024-07-31.pdf"),
    (2024, "fia_2024_formula_1_sporting_regulations_-_issue_6_-_2024-04-30_v2.pdf"),
]

COLLECTION_NAME = "f1_rules"
CHROMA_HOST = "localhost"
CHROMA_PORT = 8000


def read_all_pages(pdf_reader):
    """Read all pages from a PDF reader and return the text as a list of strings."""
    text_list = []
    for page in pdf_reader.pages:
        text_list.append(page.extract_text() or "")
    return text_list


def clean_text(text: str) -> str:
    """Remove the page headers and footers."""
    final = re.sub(r"^\s*\d{4} Formula 1 Sporting Regulations.*$", "", text, flags=re.MULTILINE)
    final = re.sub(r"^\s*©\d{4} Fédération Internationale de l[’']Automobile.*$", "", final, flags=re.MULTILINE)
    final = re.sub(r"\n{3,}", "\n\n", final).strip()
    return final


def _split_into_clauses(body: str) -> list[str]:
    """Split an article into its main clauses a), b), c)...
    without splitting on roman sub-points such as i)."""
    clause_pattern = re.compile(r"^\s*([a-z])\)\s+")
    clauses: list[str] = []
    current_lines: list[str] = []
    expected_letter = "a"

    for line in body.splitlines():
        match = clause_pattern.match(line)
        if match and match.group(1) == expected_letter:
            if current_lines:
                clauses.append("\n".join(current_lines).strip())
            current_lines = [line]
            expected_letter = chr(ord(expected_letter) + 1)
        else:
            current_lines.append(line)

    if current_lines:
        clauses.append("\n".join(current_lines).strip())

    return [c for c in clauses if c]


ROMAN_NUMERALS = [
    "i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x",
    "xi", "xii", "xiii", "xiv", "xv", "xvi", "xvii", "xviii", "xix", "xx",
]


def _split_into_roman_subpoints(block: str) -> list[str]:
    """Split a block into its roman sub-points i), ii), iii)..."""
    roman_pattern = re.compile(r"^\s*([ivx]+)\)\s+")
    subpoints: list[str] = []
    current_lines: list[str] = []
    roman_idx = 0

    for line in block.splitlines():
        match = roman_pattern.match(line)
        if (
            match
            and roman_idx < len(ROMAN_NUMERALS)
            and match.group(1) == ROMAN_NUMERALS[roman_idx]
        ):
            if current_lines:
                subpoints.append("\n".join(current_lines).strip())
            current_lines = [line]
            roman_idx += 1
        else:
            current_lines.append(line)

    if current_lines:
        subpoints.append("\n".join(current_lines).strip())

    return [s for s in subpoints if s]


def _split_into_bullets(block: str) -> list[str]:
    """Split a block into its bullet points, and keep the introduction."""
    bullet_pattern = re.compile(r"^\s*[•▪◦–-]\s+")
    parts: list[str] = []
    current_lines: list[str] = []

    for line in block.splitlines():
        if bullet_pattern.match(line) and current_lines:
            parts.append("\n".join(current_lines).strip())
            current_lines = [line]
        else:
            current_lines.append(line)

    if current_lines:
        parts.append("\n".join(current_lines).strip())

    return [p for p in parts if p]


def _split_into_sentences(block: str) -> list[str]:
    """Split a paragraph into sentences (not after Art. and No.)."""
    flattened = re.sub(r"\s+", " ", block).strip()
    sentences = re.split(r"(?<=[.!?])(?<!Art\.)(?<!No\.)\s+(?=[A-Z])", flattened)
    return [s.strip() for s in sentences if s.strip()]


def _pack_blocks(blocks: list[str], budget: int, sep: str = "\n") -> list[str]:
    """Group blocks of text, with at most `budget` characters per group."""
    packed: list[str] = []
    current: list[str] = []
    current_len = 0

    for block in blocks:
        extra = len(block) + (len(sep) if current else 0)
        if current and current_len + extra > budget:
            packed.append(sep.join(current).strip())
            current = [block]
            current_len = len(block)
        else:
            current.append(block)
            current_len += extra

    if current:
        packed.append(sep.join(current).strip())

    return [p for p in packed if p]


def _split_oversized_block(block: str, budget: int) -> list[str]:
    """Split a block that is too long:
    roman sub-points -> bullet points -> sentences -> words."""
    if len(block) <= budget:
        return [block]

    # 1. Roman sub-points
    subpoints = _split_into_roman_subpoints(block)
    if len(subpoints) > 1:
        result: list[str] = []
        for sub in subpoints:
            result.extend(_split_oversized_block(sub, budget))
        return result

    # 2. Bullet points
    bullets = _split_into_bullets(block)
    if len(bullets) > 1:
        result = []
        for bullet in bullets:
            result.extend(_split_oversized_block(bullet, budget))
        return result

    # 3. Sentences
    sentences = _split_into_sentences(block)
    if len(sentences) > 1:
        safe_sentences: list[str] = []
        for sentence in sentences:
            if len(sentence) <= budget:
                safe_sentences.append(sentence)
            else:
                safe_sentences.extend(_pack_blocks(sentence.split(), budget, sep=" "))
        return _pack_blocks(safe_sentences, budget, sep=" ")

    # 4. Last resort: words
    return _pack_blocks(block.split(), budget, sep=" ")


def chunk_articles(
    text: str,
    year: int,
    source: str,
    max_chars: int = 1000,
    min_body_chars: int = 50,
) -> list[dict]:
    """Split the text of the regulations into chunks, one or more per article."""
    article_pattern = re.compile(r"^\s*(\d+\.\d+)\s+([A-Z][^\n]+)", re.MULTILINE)
    matches = list(article_pattern.finditer(text))
    chunks: list[dict] = []

    for i, match in enumerate(matches):
        article = match.group(1)
        title = match.group(2).strip()
        body_start = match.end()
        body_end = matches[i + 1].start() if i + 1 < len(matches) else len(text)
        body = text[body_start:body_end].strip()

        if len(body) < min_body_chars:
            continue

        header = f"Article {article} — {title}"
        if len(f"{header}\n{body}") <= max_chars:
            pieces = [body]
        else:
            budget = max(max_chars - len(header) - 1, 200)
            pieces = []
            current_buffer: list[str] = []
            current_len = 0

            for clause in _split_into_clauses(body):
                if len(clause) <= budget:
                    extra = len(clause) + (1 if current_buffer else 0)
                    if current_buffer and current_len + extra > budget:
                        pieces.append("\n".join(current_buffer).strip())
                        current_buffer = [clause]
                        current_len = len(clause)
                    else:
                        current_buffer.append(clause)
                        current_len += extra
                else:
                    if current_buffer:
                        pieces.append("\n".join(current_buffer).strip())
                        current_buffer = []
                        current_len = 0
                    sub_pieces = _pack_blocks(
                        _split_oversized_block(clause, budget), budget
                    )
                    pieces.extend(sub_pieces[:-1])
                    current_buffer = [sub_pieces[-1]]
                    current_len = len(sub_pieces[-1])

            if current_buffer:
                pieces.append("\n".join(current_buffer).strip())

        for idx, piece in enumerate(pieces):
            chunks.append(
                {
                    "text": f"{header}\n{piece}",
                    "metadata": {
                        "article": article,
                        "year": year,
                        "source": source,
                        "chunk_index": idx,
                    },
                }
            )

    return chunks


def make_chunk_id(chunk: dict) -> str:
    """Identifier of a chunk: always the same for the same text, so no duplicates."""
    metadata = chunk["metadata"]
    text = chunk["text"]
    total_str = f"{metadata['year']}:{metadata['article']}:{metadata['chunk_index']}:{text}"
    return sha1(total_str.encode("utf-8")).hexdigest()


def chunk_index(chunks: list[dict], collection, batch_size: int = 100) -> int:
    """Write the chunks in ChromaDB."""
    if not chunks:
        return 0

    for k in range(0, len(chunks), batch_size):
        batch = chunks[k : k + batch_size]
        ids = [make_chunk_id(c) for c in batch]
        documents = [c["text"] for c in batch]
        metadatas = [c["metadata"] for c in batch]
        collection.upsert(ids=ids, documents=documents, metadatas=metadatas)
        print(f"Indexed {min(k + batch_size, len(chunks))}/{len(chunks)} chunks")

    return len(chunks)


if __name__ == "__main__":
    client = chromadb.HttpClient(host=CHROMA_HOST, port=CHROMA_PORT)
    client.heartbeat()
    collection = client.get_or_create_collection(name=COLLECTION_NAME)

    total_indexed = 0
    for year, filename in PDF_FILES:
        pdf_path = RULES_DIR / filename
        print(f"\n=== FIA {year}: {filename} ===")
        if not pdf_path.exists():
            print(f"File not found: {pdf_path}")
            continue

        pages = read_all_pages(PdfReader(pdf_path))
        full_text = clean_text("\n".join(pages))
        chunks = chunk_articles(full_text, year=year, source=filename)
        indexed = chunk_index(chunks, collection)
        total_indexed += indexed
        print(f"Chunks indexed for {year}: {indexed}")

    print(f"\nTotal sent: {total_indexed}")
    print(f"Total in the collection '{COLLECTION_NAME}': {collection.count()}")

    print("\n=== Test query: Safety car deployment ===")
    for year in (2024, 2025):
        results = collection.query(
            query_texts=["Safety car deployment"],
            n_results=3,
            where={"year": year},
        )
        print(f"\n--- Year {year} ---")
        for meta, doc in zip(results["metadatas"][0], results["documents"][0]):
            preview = doc.replace("\n", " ")[:220]
            print(f"[Art. {meta['article']} | {meta['year']}] {preview}...")
