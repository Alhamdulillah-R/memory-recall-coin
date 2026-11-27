-- simple parser 把整段连续汉字当成一个词，这里先把汉字、假名、谚文展开成 bigram 再交给 to_tsvector
CREATE OR REPLACE FUNCTION coin_search_terms(input text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT coalesce(string_agg(
        CASE
            WHEN piece[1] !~ '^[぀-ヿ㐀-䶿一-鿿豈-﫿가-힯]' THEN piece[1]
            WHEN char_length(piece[1]) = 1 THEN piece[1]
            ELSE (
                SELECT string_agg(substr(piece[1], position, 2), ' ' ORDER BY position)
                FROM generate_series(1, char_length(piece[1]) - 1) AS position
            )
        END,
        ' '
    ), '')
    FROM regexp_matches(
        coalesce(input, ''),
        '[぀-ヿ㐀-䶿一-鿿豈-﫿가-힯]+|[^぀-ヿ㐀-䶿一-鿿豈-﫿가-힯]+',
        'g'
    ) AS piece
$$;

ALTER TABLE memories DROP COLUMN search_tsv;

ALTER TABLE memories
    ADD COLUMN search_tsv tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', coin_search_terms(title)), 'A') ||
        setweight(to_tsvector('simple', coin_search_terms(summary)), 'A') ||
        setweight(to_tsvector('simple', coin_search_terms(content)), 'B') ||
        setweight(to_tsvector('simple', coin_search_terms(source_path)), 'C')
    ) STORED;

CREATE INDEX IF NOT EXISTS memories_search_tsv_idx ON memories USING gin(search_tsv);

-- substring 的模糊匹配只看标题和摘要，对整篇正文做 word_similarity 太慢
CREATE INDEX IF NOT EXISTS memories_head_trgm_idx
    ON memories USING gin((coalesce(title, '') || ' ' || coalesce(summary, '')) gin_trgm_ops);

ALTER TABLE source_chunks DROP COLUMN search_tsv;

ALTER TABLE source_chunks
    ADD COLUMN search_tsv tsvector GENERATED ALWAYS AS (
        to_tsvector('simple', coin_search_terms(content))
    ) STORED;

CREATE INDEX IF NOT EXISTS source_chunks_search_tsv_idx ON source_chunks USING gin(search_tsv);
