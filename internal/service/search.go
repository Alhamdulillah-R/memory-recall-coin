package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pgvector/pgvector-go"

	"github.com/Alhamdulillah-R/memory-recall-coin/internal/domain"
	"github.com/Alhamdulillah-R/memory-recall-coin/internal/embedding"
)

const (
	rrfConstant = 60.0
	// ranking boost 乘在 relevance 上，只在相关度相近时起作用
	qualityWeight  = 0.03
	localityWeight = 0.02
	pinnedWeight   = 0.03
	// hybrid relevance 各路的权重
	semanticRelevanceWeight  = 0.5
	lexicalRelevanceWeight   = 0.3
	substringRelevanceWeight = 0.2
	// semantic cosine 线性映射到 0～1 的两端
	semanticFloor   = 0.3
	semanticCeiling = 0.8
	// 非 exact 结果的 relevance 压在这条线以下，exact 命中排在上面
	exactRelevanceFloor = 0.8
	maxEvidenceQuality  = 3.0
	searchDefaultLimit  = 10
	listDefaultLimit    = 25
	// 正文裡標記推論的記號；帶這個記號的 memory 不能整條 confirmed
	inferredMarker = "[inferred]"
	// lexical 把 query 各詞用 OR 接起來，缺一個詞不再整條落選；排序交給 ts_rank_cd
	lexicalQueryExpression = `to_tsquery('simple', replace(nullif(plainto_tsquery('simple', coin_search_terms($1))::text, ''), '&', '|'))`
	// query 切出来的全部 lexeme，lexical 用它算覆盖率
	lexicalTermsExpression = `tsvector_to_array(to_tsvector('simple', coin_search_terms($1)))`
)

type searchCandidate struct {
	Result    domain.SearchResult
	UpdatedAt time.Time
}

// listCursor 是 memory_list 的 keyset 位置：上一頁最後一筆的 updated_at 與 id。
type listCursor struct {
	UpdatedAt time.Time `json:"u"`
	ID        string    `json:"i"`
}

func encodeListCursor(candidate searchCandidate) string {
	data, err := json.Marshal(listCursor{UpdatedAt: candidate.UpdatedAt, ID: candidate.Result.ID})
	if err != nil {
		return ""
	}

	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeListCursor(value string) (listCursor, error) {
	invalid := NewError(CodeInvalidArgument, "cursor is invalid; use next_cursor from the previous memory_list response")
	data, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil {
		return listCursor{}, invalid
	}
	var cursor listCursor
	if err := json.Unmarshal(data, &cursor); err != nil || cursor.ID == "" || cursor.UpdatedAt.IsZero() {
		return listCursor{}, invalid
	}

	return cursor, nil
}

type channelResult struct {
	Name       string
	Candidates []searchCandidate
	Err        error
	Duration   time.Duration
}

/**
 * SearchMemory executes filtered retrieval channels concurrently and fuses them with RRF.
 * @return ranked memories and source chunks with score breakdown
 */
func (s *Store) SearchMemory(ctx context.Context, input SearchMemoryInput) (domain.SearchResponse, error) {
	startedAt := time.Now()
	namespace, err := s.resolveOptionalNamespaceSelector(ctx, input.Namespace, input.NamespaceSequence)
	if err != nil {
		return domain.SearchResponse{}, err
	}
	input.Namespace = namespace
	input.NamespaceSequence = nil

	normalized, err := normalizeSearchInput(input)
	if err != nil {
		return domain.SearchResponse{}, err
	}
	if normalized.RetrievalMode == "list" {
		return s.listMemory(ctx, normalized, startedAt)
	}

	channels := selectedChannels(normalized.RetrievalMode)
	results := make(chan channelResult, len(channels))
	var queryVector *pgvector.Vector
	var waitGroup sync.WaitGroup
	for _, channel := range channels {
		channel := channel
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()

			channelStartedAt := time.Now()
			var candidates []searchCandidate
			var queryErr error
			if channel == "semantic" {
				candidates, queryVector, queryErr = s.semanticCandidates(ctx, normalized)
			} else {
				candidates, queryErr = s.textCandidates(ctx, normalized, channel)
			}
			results <- channelResult{
				Name:       channel,
				Candidates: candidates,
				Err:        queryErr,
				Duration:   time.Since(channelStartedAt),
			}
		}()
	}
	waitGroup.Wait()
	close(results)

	channelCandidates := make(map[string][]searchCandidate, len(channels))
	channelDurations := make(map[string]int64, len(channels))
	semanticError := ""
	semanticEnabled := s.embedding != nil && s.embedding.Enabled()
	for result := range results {
		channelDurations[result.Name] = result.Duration.Milliseconds()
		if result.Err != nil {
			if result.Name == "semantic" && normalized.RetrievalMode == "hybrid" {
				semanticError = result.Err.Error()
				continue
			}
			return domain.SearchResponse{}, result.Err
		}
		channelCandidates[result.Name] = result.Candidates
	}
	if queryVector != nil && semanticError == "" {
		backfillStartedAt := time.Now()
		if err := s.backfillSemanticScores(ctx, channelCandidates, *queryVector); err != nil {
			return domain.SearchResponse{}, err
		}
		channelDurations["semantic_backfill"] = time.Since(backfillStartedAt).Milliseconds()
	}

	fused := fuseCandidates(
		channelCandidates,
		normalized.Caller,
		normalized.RetrievalMode,
		normalized.ScopeMode,
		normalized.Query,
	)
	fused = filterByMinRelevance(fused, normalized.MinRelevance)
	applySearchDetail(fused, normalized.DetailLevel)
	if normalized.LimitPerKind {
		fused = truncatePerKind(fused, normalized.Limit)
	} else if len(fused) > normalized.Limit {
		fused = fused[:normalized.Limit]
	}

	counts := make(map[string]int, len(channelCandidates))
	for name, candidates := range channelCandidates {
		counts[name] = len(candidates)
	}

	return domain.SearchResponse{
		Results:         fused,
		Query:           normalized.Query,
		Namespace:       normalized.Namespace,
		NamespaceMatch:  normalized.NamespaceMatch,
		ScopeMode:       normalized.ScopeMode,
		DetailLevel:     normalized.DetailLevel,
		SemanticEnabled: semanticEnabled,
		SemanticError:   semanticError,
		DurationMS:      time.Since(startedAt).Milliseconds(),
		CandidateCounts: counts,
		ChannelMS:       channelDurations,
	}, nil
}

/**
 * ListMemory executes filter-only memory browsing and removes retrieval diagnostics.
 * @return listed memories in the dedicated list response contract
 */
func (s *Store) ListMemory(ctx context.Context, input ListMemoryInput) (domain.MemoryListResponse, error) {
	if input.DetailLevel == "" {
		input.DetailLevel = domain.SearchDetailCompact
	}

	response, err := s.SearchMemory(ctx, input.SearchInput())
	if err != nil {
		return domain.MemoryListResponse{}, err
	}

	return domain.NewMemoryListResponse(response), nil
}

func normalizeSearchInput(input SearchMemoryInput) (SearchMemoryInput, error) {
	normalizedNamespace, namespaceMatch, err := normalizeSearchNamespace(input.Namespace, input.NamespaceMatch)
	if err != nil {
		return SearchMemoryInput{}, err
	}
	input.Namespace = normalizedNamespace
	input.NamespaceMatch = namespaceMatch
	input.Query = strings.TrimSpace(input.Query)
	if input.Query == "" && input.RetrievalMode != "list" {
		return SearchMemoryInput{}, NewError(CodeInvalidArgument, "query is required")
	}
	if input.RetrievalMode == "" {
		input.RetrievalMode = "hybrid"
	}
	switch input.RetrievalMode {
	case "hybrid", "exact", "substring", "lexical", "semantic", "list":
	default:
		return SearchMemoryInput{}, NewError(CodeInvalidArgument, "unsupported retrieval_mode")
	}
	if input.DetailLevel == "" {
		input.DetailLevel = domain.SearchDetailFull
	}
	switch input.DetailLevel {
	case domain.SearchDetailIndex, domain.SearchDetailCompact, domain.SearchDetailEvidence, domain.SearchDetailFull:
	default:
		return SearchMemoryInput{}, NewError(CodeInvalidArgument, "unsupported detail_level")
	}
	if input.MinRelevance != nil {
		if math.IsNaN(*input.MinRelevance) || math.IsInf(*input.MinRelevance, 0) {
			return SearchMemoryInput{}, NewError(CodeInvalidArgument, "min_relevance must be finite")
		}
		if *input.MinRelevance < 0 || *input.MinRelevance > 1 {
			return SearchMemoryInput{}, NewError(CodeInvalidArgument, "min_relevance must be between 0 and 1")
		}
		if input.RetrievalMode == "list" {
			return SearchMemoryInput{}, NewError(CodeInvalidArgument, "min_relevance is not supported for list retrieval")
		}
	}
	if input.ScopeMode == "" {
		input.ScopeMode = domain.SearchPreferLocal
	}
	switch input.ScopeMode {
	case domain.SearchPreferLocal, domain.SearchLocalOnly, domain.SearchProjectOnly, domain.SearchAllDevices:
	default:
		return SearchMemoryInput{}, NewError(CodeInvalidArgument, "unsupported scope_mode")
	}
	if input.Limit <= 0 {
		input.Limit = searchDefaultLimit
		if input.RetrievalMode == "list" {
			input.Limit = listDefaultLimit
		}
	}
	if input.Limit > 100 {
		input.Limit = 100
	}
	if strings.TrimSpace(input.Cursor) != "" && input.RetrievalMode != "list" {
		return SearchMemoryInput{}, NewError(CodeInvalidArgument, "cursor is supported only by memory_list")
	}
	if input.CandidateLimit <= 0 {
		input.CandidateLimit = 100
	}
	if input.CandidateLimit < 10 {
		input.CandidateLimit = 10
	}
	if input.CandidateLimit > 500 {
		input.CandidateLimit = 500
	}
	input.TagsAny = normalizeTags(input.TagsAny)
	input.TagsAll = normalizeTags(input.TagsAll)
	normalizedKinds, err := normalizeSearchKinds(input.Kinds)
	if err != nil {
		return SearchMemoryInput{}, err
	}
	input.Kinds = normalizedKinds
	for _, memoryType := range input.Types {
		if err := validateMemoryType(memoryType); err != nil {
			return SearchMemoryInput{}, err
		}
	}

	return input, nil
}

/**
 * normalizeSearchNamespace 決定檢索範圍：有 selector 時預設 exact，沒有 selector 時只能是 all（全庫）。
 */
func normalizeSearchNamespace(namespace, namespaceMatch string) (string, string, error) {
	if strings.TrimSpace(namespace) == "" {
		if namespaceMatch != "" && namespaceMatch != domain.NamespaceMatchAll {
			return "", "", NewError(
				CodeInvalidArgument,
				"namespace_match "+namespaceMatch+" requires a namespace selector; omit namespace_match or use all",
			)
		}

		return "", domain.NamespaceMatchAll, nil
	}

	normalized, err := normalizeNamespace(namespace)
	if err != nil {
		return "", "", err
	}
	if namespaceMatch == "" {
		namespaceMatch = domain.NamespaceMatchExact
	}
	switch namespaceMatch {
	case domain.NamespaceMatchExact, domain.NamespaceMatchSubtree:
	case domain.NamespaceMatchAll:
		return "", "", NewError(CodeInvalidArgument, "namespace_match all cannot be combined with a namespace selector")
	default:
		return "", "", NewError(CodeInvalidArgument, "namespace_match must be exact, subtree, or all")
	}

	return normalized, namespaceMatch, nil
}

func selectedChannels(mode string) []string {
	if mode == "hybrid" {
		return []string{"exact", "substring", "lexical", "semantic"}
	}

	return []string{mode}
}

func normalizeSearchKinds(kinds []string) ([]string, error) {
	if len(kinds) == 0 {
		return nil, nil
	}

	normalized := make([]string, 0, len(kinds))
	seen := make(map[string]struct{}, len(kinds))
	for _, rawKind := range kinds {
		kind := strings.ToLower(strings.TrimSpace(rawKind))
		switch kind {
		case "memory", "source_chunk":
		default:
			return nil, NewError(CodeInvalidArgument, "unsupported result kind")
		}
		if _, exists := seen[kind]; exists {
			continue
		}
		seen[kind] = struct{}{}
		normalized = append(normalized, kind)
	}

	return normalized, nil
}

func resultKindAllowed(kinds []string, expected string) bool {
	if len(kinds) == 0 {
		return true
	}
	for _, kind := range kinds {
		if kind == expected {
			return true
		}
	}

	return false
}

/**
 * listMemory returns filter-only results ordered by update time without invoking retrieval channels.
 * @param ctx     request context
 * @param input   normalized search filters
 * @param started request start time
 * @return        memory or source chunk listing
 */
func (s *Store) listMemory(
	ctx context.Context,
	input SearchMemoryInput,
	started time.Time,
) (domain.SearchResponse, error) {
	memoryOnly := !resultKindAllowed(input.Kinds, "source_chunk")
	var cursor *listCursor
	if strings.TrimSpace(input.Cursor) != "" {
		if !memoryOnly {
			return domain.SearchResponse{}, NewError(CodeInvalidArgument, "cursor is supported only for memory listings")
		}
		decoded, err := decodeListCursor(input.Cursor)
		if err != nil {
			return domain.SearchResponse{}, err
		}
		cursor = &decoded
	}

	candidates := make([]searchCandidate, 0)
	if resultKindAllowed(input.Kinds, "memory") {
		memoryCandidates, err := s.queryMemoryList(ctx, input, cursor)
		if err != nil {
			return domain.SearchResponse{}, err
		}
		candidates = append(candidates, memoryCandidates...)
	}
	if !memoryOnly {
		sourceCandidates, err := s.querySourceList(ctx, input)
		if err != nil {
			return domain.SearchResponse{}, err
		}
		candidates = append(candidates, sourceCandidates...)
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if !candidates[i].UpdatedAt.Equal(candidates[j].UpdatedAt) {
			return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
		}
		return candidateKey(candidates[i]) < candidateKey(candidates[j])
	})

	// 多撈一筆只是為了知道有沒有下一頁
	nextCursor := ""
	if len(candidates) > input.Limit {
		candidates = candidates[:input.Limit]
		if memoryOnly {
			nextCursor = encodeListCursor(candidates[len(candidates)-1])
		}
	}

	results := make([]domain.SearchResult, len(candidates))
	for index, candidate := range candidates {
		result := candidate.Result
		decorateSearchResult(&result, input.Caller, input.ScopeMode, "")
		result.Score.Relevance = 0
		result.Score.RankingBoost = 0
		result.Score.Final = 0
		results[index] = result
	}
	applySearchDetail(results, input.DetailLevel)

	return domain.SearchResponse{
		Results:         results,
		Query:           input.Query,
		Namespace:       input.Namespace,
		NamespaceMatch:  input.NamespaceMatch,
		ScopeMode:       input.ScopeMode,
		DetailLevel:     input.DetailLevel,
		SemanticEnabled: s.embedding != nil && s.embedding.Enabled(),
		DurationMS:      time.Since(started).Milliseconds(),
		CandidateCounts: map[string]int{"list": len(results)},
		NextCursor:      nextCursor,
	}, nil
}

func (s *Store) queryMemoryList(
	ctx context.Context,
	input SearchMemoryInput,
	cursor *listCursor,
) ([]searchCandidate, error) {
	filters, args, err := buildMemoryFilters(input, "m", nil)
	if err != nil {
		return nil, err
	}
	if cursor != nil {
		args = append(args, cursor.UpdatedAt, cursor.ID)
		filters += fmt.Sprintf(
			" AND (m.updated_at < $%d OR (m.updated_at = $%d AND m.id > $%d))",
			len(args)-1,
			len(args)-1,
			len(args),
		)
	}
	args = append(args, input.Limit+1)

	query := `SELECT ` + memorySearchColumns(`0.0`) + `
        FROM memories m
        WHERE ` + filters + `
        ORDER BY m.updated_at DESC, m.id
        LIMIT $` + fmt.Sprint(len(args))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "list memory candidates", err)
	}
	defer rows.Close()

	return scanSearchCandidates(rows, "list")
}

func (s *Store) querySourceList(ctx context.Context, input SearchMemoryInput) ([]searchCandidate, error) {
	if !sourceTypeAllowed(input.Types) || len(input.TagsAll) > 0 || len(input.TagsAny) > 0 || input.PinnedOnly {
		return nil, nil
	}

	filters, args, err := buildSourceFilters(input, "s", nil)
	if err != nil {
		return nil, err
	}
	args = append(args, input.Limit+1)

	query := `SELECT ` + sourceSearchColumns(`0.0`) + `
        FROM source_chunks c
        JOIN sources s ON s.current_content_id = c.content_id
        WHERE ` + filters + `
        ORDER BY s.updated_at DESC, c.id
        LIMIT $` + fmt.Sprint(len(args))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "list source candidates", err)
	}
	defer rows.Close()

	return scanSearchCandidates(rows, "list")
}

func (s *Store) textCandidates(ctx context.Context, input SearchMemoryInput, channel string) ([]searchCandidate, error) {
	memoryCandidates := make([]searchCandidate, 0)
	if resultKindAllowed(input.Kinds, "memory") {
		var err error
		memoryCandidates, err = s.queryMemoryTextChannel(ctx, input, channel)
		if err != nil {
			return nil, err
		}
	}

	sourceCandidates := make([]searchCandidate, 0)
	if resultKindAllowed(input.Kinds, "source_chunk") {
		var err error
		sourceCandidates, err = s.querySourceTextChannel(ctx, input, channel)
		if err != nil {
			return nil, err
		}
	}

	// 两种 kind 各自已经截到 CandidateLimit，合并后不再截，否则 chunk 数量多会把 memory 挤掉
	candidates := append(memoryCandidates, sourceCandidates...)
	sortCandidatesByChannel(candidates, channel)

	return candidates, nil
}

/**
 * semanticCandidates 做向量近邻召回，同时把 query 向量交回去给其余候选补算 semantic 分。
 */
func (s *Store) semanticCandidates(
	ctx context.Context,
	input SearchMemoryInput,
) ([]searchCandidate, *pgvector.Vector, error) {
	if s.embedding == nil || !s.embedding.Enabled() {
		return nil, nil, NewError(CodeUnavailable, "semantic retrieval is disabled")
	}
	vector, err := s.embedding.EmbedQuery(ctx, input.Query)
	if err != nil {
		return nil, nil, WrapError(CodeUnavailable, "generate query embedding", err)
	}
	if len(vector) != embedding.Dimensions {
		return nil, nil, NewError(CodeInternal, "embedding provider returned an invalid query vector")
	}
	nonZero := false
	for _, value := range vector {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, nil, NewError(CodeInternal, "embedding provider returned a non-finite query vector")
		}
		if value != 0 {
			nonZero = true
		}
	}
	if !nonZero {
		return nil, nil, NewError(CodeInternal, "embedding provider returned a zero query vector")
	}
	queryVector := pgvector.NewVector(vector)

	memoryCandidates := make([]searchCandidate, 0)
	if resultKindAllowed(input.Kinds, "memory") {
		memoryCandidates, err = s.queryMemorySemantic(ctx, input, queryVector)
		if err != nil {
			return nil, nil, err
		}
	}

	sourceCandidates := make([]searchCandidate, 0)
	if resultKindAllowed(input.Kinds, "source_chunk") {
		sourceCandidates, err = s.querySourceSemantic(ctx, input, queryVector)
		if err != nil {
			return nil, nil, err
		}
	}
	candidates := append(memoryCandidates, sourceCandidates...)
	sortCandidatesByChannel(candidates, "semantic")

	return candidates, &queryVector, nil
}

/**
 * backfillSemanticScores 给文字几路召回、但没进向量近邻前 N 的候选补算 cosine，让加权融合时每条都有 semantic 分。
 */
func (s *Store) backfillSemanticScores(
	ctx context.Context,
	channelCandidates map[string][]searchCandidate,
	queryVector pgvector.Vector,
) error {
	scored := make(map[string]bool)
	for _, candidate := range channelCandidates["semantic"] {
		scored[candidateKey(candidate)] = true
	}

	memoryIDs := make([]string, 0)
	chunkIDs := make([]string, 0)
	for channel, candidates := range channelCandidates {
		if channel == "semantic" {
			continue
		}
		for _, candidate := range candidates {
			key := candidateKey(candidate)
			if scored[key] {
				continue
			}
			scored[key] = true
			if candidate.Result.Kind == "memory" {
				memoryIDs = append(memoryIDs, candidate.Result.ID)
			} else {
				chunkIDs = append(chunkIDs, candidate.Result.ID)
			}
		}
	}

	scores := make(map[string]float64, len(memoryIDs)+len(chunkIDs))
	if len(memoryIDs) > 0 {
		if err := s.collectSemanticScores(ctx, scores, "memory", `
			SELECT id, 1.0 - (embedding <=> $1)
			FROM memories
			WHERE id = ANY($2) AND embedding IS NOT NULL AND embedding_model = $3
		`, queryVector, memoryIDs); err != nil {
			return err
		}
	}
	if len(chunkIDs) > 0 {
		if err := s.collectSemanticScores(ctx, scores, "source_chunk", `
			SELECT id, 1.0 - (embedding <=> $1)
			FROM source_chunks
			WHERE id = ANY($2) AND embedding IS NOT NULL AND embedding_model = $3
		`, queryVector, chunkIDs); err != nil {
			return err
		}
	}

	for channel, candidates := range channelCandidates {
		if channel == "semantic" {
			continue
		}
		for index := range candidates {
			score, exists := scores[candidates[index].Result.Kind+"\x00"+candidates[index].Result.ID]
			if exists {
				candidates[index].Result.Score.Semantic = finiteScore(score)
			}
		}
	}

	return nil
}

func (s *Store) collectSemanticScores(
	ctx context.Context,
	scores map[string]float64,
	kind string,
	query string,
	queryVector pgvector.Vector,
	ids []string,
) error {
	rows, err := s.pool.Query(ctx, query, queryVector, ids, s.embeddingProviderName)
	if err != nil {
		return WrapError(CodeInternal, "backfill "+kind+" semantic scores", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		var score float64
		if err := rows.Scan(&id, &score); err != nil {
			return WrapError(CodeInternal, "scan "+kind+" semantic score", err)
		}
		scores[kind+"\x00"+id] = score
	}
	if err := rows.Err(); err != nil {
		return WrapError(CodeInternal, "read "+kind+" semantic scores", err)
	}

	return nil
}

func (s *Store) queryMemoryTextChannel(ctx context.Context, input SearchMemoryInput, channel string) ([]searchCandidate, error) {
	args := []any{input.Query}
	substringPatternPlaceholder := ""
	tokensPlaceholder := ""
	tokenPatternsPlaceholder := ""
	if channel == "substring" {
		args = append(args, "%"+escapeLikePattern(input.Query)+"%")
		substringPatternPlaceholder = "$" + fmt.Sprint(len(args))

		tokens := substringTokens(input.Query)
		args = append(args, tokens)
		tokensPlaceholder = "$" + fmt.Sprint(len(args))
		args = append(args, likePatterns(tokens))
		tokenPatternsPlaceholder = "$" + fmt.Sprint(len(args))
	}
	filters, args, err := buildMemoryFilters(input, "m", args)
	if err != nil {
		return nil, err
	}
	args = append(args, input.CandidateLimit)
	limitPlaceholder := fmt.Sprintf("$%d", len(args))

	weights := ""
	var predicate string
	var scoreExpression string
	switch channel {
	case "exact":
		predicate = `(m.id = $1 OR lower(m.title) = lower($1) OR lower(m.content) = lower($1)
            OR lower(coalesce(m.source_path, '')) = lower($1) OR lower(coalesce(m.source_hash, '')) = lower($1)
            OR lower($1) = ANY(m.tags))`
		scoreExpression = `CASE
            WHEN m.id = $1 THEN 5.0
            WHEN lower(coalesce(m.source_hash, '')) = lower($1) THEN 4.5
            WHEN lower(coalesce(m.source_path, '')) = lower($1) THEN 4.0
            WHEN lower(m.title) = lower($1) THEN 3.5
            WHEN lower(m.content) = lower($1) THEN 3.0
            WHEN lower($1) = ANY(m.tags) THEN 2.0
            ELSE 0.0 END`
	case "substring":
		// 每个条件单独走 trigram 索引再 UNION，写成一个 OR 会让 planner 退回逐行算 word_similarity
		predicate = `m.id IN (
            SELECT id FROM memories WHERE search_text ILIKE ` + substringPatternPlaceholder + ` ESCAPE E'\\'
            UNION SELECT id FROM memories WHERE search_text ILIKE ANY(` + tokenPatternsPlaceholder + `)
            UNION SELECT id FROM memories WHERE $1 <% ` + memoryHeadExpression("memories") + `
        )`
		weights = substringWeightsExpression("memories", "search_text", tokensPlaceholder, tokenPatternsPlaceholder)
		scoreExpression = substringScoreExpression("m.search_text", memoryHeadExpression("m"))
	case "lexical":
		predicate = `m.search_tsv @@ ` + lexicalQueryExpression
		weights = lexicalWeightsExpression("memories")
		scoreExpression = lexicalScoreExpression("m.search_tsv")
	default:
		return nil, NewError(CodeInternal, "unknown text channel")
	}

	query := weights + `SELECT ` + memorySearchColumns(scoreExpression) + `
        FROM memories m
        WHERE ` + predicate + ` AND ` + filters + `
        ORDER BY channel_score DESC, m.updated_at DESC, m.id
        LIMIT ` + limitPlaceholder

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "query "+channel+" memory candidates", err)
	}
	defer rows.Close()

	candidates, err := scanSearchCandidates(rows, channel)
	if err != nil {
		return nil, err
	}

	return candidates, nil
}

func (s *Store) querySourceTextChannel(ctx context.Context, input SearchMemoryInput, channel string) ([]searchCandidate, error) {
	if !sourceTypeAllowed(input.Types) || len(input.TagsAll) > 0 || len(input.TagsAny) > 0 || input.PinnedOnly {
		return nil, nil
	}

	args := []any{input.Query}
	substringPatternPlaceholder := ""
	tokensPlaceholder := ""
	tokenPatternsPlaceholder := ""
	if channel == "substring" {
		args = append(args, "%"+escapeLikePattern(input.Query)+"%")
		substringPatternPlaceholder = "$" + fmt.Sprint(len(args))

		tokens := substringTokens(input.Query)
		args = append(args, tokens)
		tokensPlaceholder = "$" + fmt.Sprint(len(args))
		args = append(args, likePatterns(tokens))
		tokenPatternsPlaceholder = "$" + fmt.Sprint(len(args))
	}
	filters, args, err := buildSourceFilters(input, "s", args)
	if err != nil {
		return nil, err
	}
	args = append(args, input.CandidateLimit)
	limitPlaceholder := fmt.Sprintf("$%d", len(args))

	weights := ""
	var predicate string
	var scoreExpression string
	switch channel {
	case "exact":
		predicate = `(c.id = $1 OR s.id = $1 OR lower(c.content) = lower($1)
            OR lower(s.original_absolute_path) = lower($1) OR lower(s.content_hash) = lower($1))`
		scoreExpression = `CASE
            WHEN c.id = $1 OR s.id = $1 THEN 5.0
            WHEN lower(s.content_hash) = lower($1) THEN 4.5
            WHEN lower(s.original_absolute_path) = lower($1) THEN 4.0
            WHEN lower(c.content) = lower($1) THEN 3.0
            ELSE 0.0 END`
	case "substring":
		predicate = `(c.id IN (
                SELECT id FROM source_chunks WHERE content ILIKE ` + substringPatternPlaceholder + ` ESCAPE E'\\'
                UNION SELECT id FROM source_chunks WHERE content ILIKE ANY(` + tokenPatternsPlaceholder + `)
                UNION SELECT id FROM source_chunks WHERE $1 <% content
            )
            OR s.original_absolute_path ILIKE ` + substringPatternPlaceholder + ` ESCAPE E'\\')`
		weights = substringWeightsExpression("source_chunks", "content", tokensPlaceholder, tokenPatternsPlaceholder)
		scoreExpression = `greatest(` + substringScoreExpression("c.content", "c.content") + `,
            ` + substringScoreExpression("s.original_absolute_path", "s.original_absolute_path") + `)`
	case "lexical":
		predicate = `c.search_tsv @@ ` + lexicalQueryExpression
		weights = lexicalWeightsExpression("source_chunks")
		scoreExpression = lexicalScoreExpression("c.search_tsv")
	default:
		return nil, NewError(CodeInternal, "unknown source text channel")
	}

	query := weights + `SELECT ` + sourceSearchColumns(scoreExpression) + `
        FROM source_chunks c
        JOIN sources s ON s.current_content_id = c.content_id
        WHERE ` + predicate + ` AND ` + filters + `
        ORDER BY channel_score DESC, s.updated_at DESC, c.id
        LIMIT ` + limitPlaceholder

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "query "+channel+" source candidates", err)
	}
	defer rows.Close()

	return scanSearchCandidates(rows, channel)
}

func (s *Store) queryMemorySemantic(ctx context.Context, input SearchMemoryInput, vector pgvector.Vector) ([]searchCandidate, error) {
	args := []any{vector}
	filters, args, err := buildMemoryFilters(input, "m", args)
	if err != nil {
		return nil, err
	}
	args = append(args, s.embeddingProviderName)
	modelPlaceholder := fmt.Sprintf("$%d", len(args))
	args = append(args, input.CandidateLimit)

	query := `SELECT ` + memorySearchColumns(`coalesce(1.0 - (m.embedding <=> $1), 0.0)`) + `
		FROM memories m
		WHERE m.embedding IS NOT NULL AND m.embedding_model = ` + modelPlaceholder + ` AND ` + filters + `
        ORDER BY m.embedding <=> $1, m.updated_at DESC, m.id
        LIMIT $` + fmt.Sprint(len(args))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "query semantic memory candidates", err)
	}
	defer rows.Close()

	return scanSearchCandidates(rows, "semantic")
}

func (s *Store) querySourceSemantic(ctx context.Context, input SearchMemoryInput, vector pgvector.Vector) ([]searchCandidate, error) {
	if !sourceTypeAllowed(input.Types) || len(input.TagsAll) > 0 || len(input.TagsAny) > 0 || input.PinnedOnly {
		return nil, nil
	}

	args := []any{vector}
	filters, args, err := buildSourceFilters(input, "s", args)
	if err != nil {
		return nil, err
	}
	args = append(args, s.embeddingProviderName)
	modelPlaceholder := fmt.Sprintf("$%d", len(args))
	args = append(args, input.CandidateLimit)

	query := `SELECT ` + sourceSearchColumns(`coalesce(1.0 - (c.embedding <=> $1), 0.0)`) + `
		FROM source_chunks c
		JOIN sources s ON s.current_content_id = c.content_id
		WHERE c.embedding IS NOT NULL AND c.embedding_model = ` + modelPlaceholder + ` AND ` + filters + `
        ORDER BY c.embedding <=> $1, s.updated_at DESC, c.id
        LIMIT $` + fmt.Sprint(len(args))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, WrapError(CodeInternal, "query semantic source candidates", err)
	}
	defer rows.Close()

	return scanSearchCandidates(rows, "semantic")
}

func buildMemoryFilters(input SearchMemoryInput, alias string, args []any) (string, []any, error) {
	conditions, args := appendNamespaceFilter(nil, args, alias+".namespace", input.Namespace, input.NamespaceMatch)
	if !input.IncludeDeleted {
		conditions = append(conditions, alias+".lifecycle_status <> 'deleted'")
	}
	if !input.IncludeExpired {
		conditions = append(conditions, alias+".lifecycle_status <> 'expired'", "("+alias+".expires_at IS NULL OR "+alias+".expires_at > statement_timestamp())")
	}
	if !input.IncludeRefuted {
		conditions = append(conditions, alias+".lifecycle_status <> 'refuted'")
	}
	if !input.IncludeSuperseded {
		conditions = append(conditions, alias+".lifecycle_status <> 'superseded'")
	}
	conditions, args = appendScopeFilter(conditions, args, input, alias)

	if len(input.TagsAny) > 0 {
		args = append(args, input.TagsAny)
		conditions = append(conditions, alias+".tags && $"+fmt.Sprint(len(args))+"::text[]")
	}
	if len(input.TagsAll) > 0 {
		args = append(args, input.TagsAll)
		conditions = append(conditions, alias+".tags @> $"+fmt.Sprint(len(args))+"::text[]")
	}
	if len(input.Types) > 0 {
		args = append(args, input.Types)
		conditions = append(conditions, alias+".memory_type = ANY($"+fmt.Sprint(len(args))+"::text[])")
	}
	if input.PinnedOnly {
		conditions = append(conditions, alias+".pinned")
	}
	if len(input.MetadataContains) > 0 {
		metadata, err := json.Marshal(input.MetadataContains)
		if err != nil {
			return "", nil, WrapError(CodeInvalidArgument, "encode metadata_contains", err)
		}
		args = append(args, metadata)
		conditions = append(conditions, alias+".metadata @> $"+fmt.Sprint(len(args))+"::jsonb")
	}
	if input.SourcePath != "" {
		args = append(args, "%"+escapeLikePattern(input.SourcePath)+"%")
		conditions = append(conditions, alias+".source_path ILIKE $"+fmt.Sprint(len(args))+` ESCAPE E'\\'`)
	}
	conditions, args = appendTimeFilter(conditions, args, alias+".created_at", input.CreatedAfter.TimeValue(), input.CreatedBefore.TimeValue())
	conditions, args = appendTimeFilter(conditions, args, alias+".updated_at", input.UpdatedAfter.TimeValue(), input.UpdatedBefore.TimeValue())
	conditions, args = appendTimeFilter(conditions, args, alias+".observed_at", input.ObservedAfter.TimeValue(), input.ObservedBefore.TimeValue())

	return strings.Join(conditions, " AND "), args, nil
}

func buildSourceFilters(input SearchMemoryInput, alias string, args []any) (string, []any, error) {
	conditions, args := appendNamespaceFilter(nil, args, alias+".namespace", input.Namespace, input.NamespaceMatch)
	if input.IncludeDeleted {
		conditions = append(conditions, alias+".lifecycle_status IN ('active', 'deleted')")
	} else {
		conditions = append(conditions, alias+".lifecycle_status = 'active'")
	}
	if !input.IncludeExpired {
		conditions = append(conditions, "("+alias+".expires_at IS NULL OR "+alias+".expires_at > statement_timestamp())")
	}
	conditions, args = appendScopeFilter(conditions, args, input, alias)
	if len(input.MetadataContains) > 0 {
		metadata, err := json.Marshal(input.MetadataContains)
		if err != nil {
			return "", nil, WrapError(CodeInvalidArgument, "encode source metadata_contains", err)
		}
		args = append(args, metadata)
		conditions = append(conditions, alias+".metadata @> $"+fmt.Sprint(len(args))+"::jsonb")
	}
	if input.SourcePath != "" {
		args = append(args, "%"+escapeLikePattern(input.SourcePath)+"%")
		conditions = append(conditions, alias+".original_absolute_path ILIKE $"+fmt.Sprint(len(args))+` ESCAPE E'\\'`)
	}
	conditions, args = appendTimeFilter(conditions, args, alias+".created_at", input.CreatedAfter.TimeValue(), input.CreatedBefore.TimeValue())
	conditions, args = appendTimeFilter(conditions, args, alias+".updated_at", input.UpdatedAfter.TimeValue(), input.UpdatedBefore.TimeValue())
	conditions, args = appendTimeFilter(conditions, args, alias+".mtime", input.ObservedAfter.TimeValue(), input.ObservedBefore.TimeValue())

	return strings.Join(conditions, " AND "), args, nil
}

func appendNamespaceFilter(
	conditions []string,
	args []any,
	column string,
	namespace string,
	namespaceMatch string,
) ([]string, []any) {
	if namespaceMatch == domain.NamespaceMatchAll {
		return conditions, args
	}

	args = append(args, namespace)
	exactPlaceholder := "$" + fmt.Sprint(len(args))
	if namespaceMatch != domain.NamespaceMatchSubtree {
		return append(conditions, column+" = "+exactPlaceholder), args
	}

	args = append(args, escapeLikePattern(namespace)+"/%")
	subtreePlaceholder := "$" + fmt.Sprint(len(args))
	condition := "(" + column + " = " + exactPlaceholder + " OR " +
		column + " LIKE " + subtreePlaceholder + ` ESCAPE E'\\')`

	return append(conditions, condition), args
}

func appendScopeFilter(conditions []string, args []any, input SearchMemoryInput, alias string) ([]string, []any) {
	switch input.ScopeMode {
	case domain.SearchLocalOnly:
		args = append(args, input.Caller.InstallationCode, input.Caller.DeviceCode, input.Caller.WorkspaceCode)
		base := len(args) - 2
		conditions = append(conditions, fmt.Sprintf(`(
            (%s.scope_type = 'installation' AND %s.scope_id = $%d) OR
            (%s.scope_type = 'device' AND %s.scope_id = $%d) OR
            (%s.scope_type = 'workspace' AND %s.scope_id = $%d)
        )`, alias, alias, base, alias, alias, base+1, alias, alias, base+2))
	case domain.SearchProjectOnly:
		conditions = append(conditions, alias+".scope_type = 'project'")
	case domain.SearchPreferLocal, domain.SearchAllDevices:
	}

	return conditions, args
}

func appendTimeFilter(
	conditions []string,
	args []any,
	column string,
	after *time.Time,
	before *time.Time,
) ([]string, []any) {
	if after != nil {
		args = append(args, after)
		conditions = append(conditions, column+" >= $"+fmt.Sprint(len(args)))
	}
	if before != nil {
		args = append(args, before)
		conditions = append(conditions, column+" <= $"+fmt.Sprint(len(args)))
	}

	return conditions, args
}

func escapeLikePattern(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `%`, `\%`)
	value = strings.ReplaceAll(value, `_`, `\_`)

	return value
}

/**
 * substringTokens 把 query 按空白切成词，单字词不参与覆盖率；切不出词时整串当一个词。
 */
func substringTokens(query string) []string {
	tokens := make([]string, 0)
	seen := make(map[string]bool)
	for _, field := range strings.Fields(query) {
		token := strings.ToLower(field)
		if utf8.RuneCountInString(token) < 2 || seen[token] {
			continue
		}
		seen[token] = true
		tokens = append(tokens, token)
	}
	if len(tokens) == 0 {
		return []string{strings.ToLower(strings.TrimSpace(query))}
	}

	return tokens
}

func likePatterns(tokens []string) []string {
	patterns := make([]string, len(tokens))
	for index, token := range tokens {
		patterns[index] = "%" + escapeLikePattern(token) + "%"
	}

	return patterns
}

/**
 * substringWeightsExpression 生成 query_tokens CTE：每个查询词按它在整张表里的文档频率给 IDF 权重。
 */
func substringWeightsExpression(table, column, tokensPlaceholder, patternsPlaceholder string) string {
	return `WITH query_tokens AS MATERIALIZED (
            SELECT query_token.token,
                ln(1 + (SELECT count(*) FROM ` + table + `)::double precision
                    / (1 + (SELECT count(*) FROM ` + table + ` AS doc WHERE doc.` + column + ` ILIKE query_token.pattern))) AS weight
            FROM unnest(` + tokensPlaceholder + `::text[], ` + patternsPlaceholder + `::text[]) AS query_token(token, pattern)
        )
        `
}

/**
 * substringScoreExpression 给 substring 打分：整串命中 1，否则按命中词的 IDF 占比，再不行才看 fuzzyColumn 上的 word_similarity。
 */
func substringScoreExpression(column, fuzzyColumn string) string {
	return `CASE WHEN strpos(lower(` + column + `), lower($1)) > 0 THEN 1.0
            ELSE greatest(
                0.9 * coalesce(
                    (SELECT sum(weight) FROM query_tokens WHERE strpos(lower(` + column + `), token) > 0)
                    / nullif((SELECT sum(weight) FROM query_tokens), 0),
                    0
                ),
                0.5 * word_similarity($1, ` + fuzzyColumn + `)
            ) END`
}

/**
 * memoryHeadExpression 是 memory 的标题加摘要，和 memories_head_trgm_idx 的索引表达式一字不差。
 */
func memoryHeadExpression(alias string) string {
	return `(coalesce(` + alias + `.title, '') || ' ' || coalesce(` + alias + `.summary, ''))`
}

/**
 * lexicalWeightsExpression 生成 query_terms CTE：每个 lexeme 按它在整张表里的文档频率给 IDF 权重。
 */
func lexicalWeightsExpression(table string) string {
	return `WITH query_terms AS MATERIALIZED (
            SELECT term,
                ln(1 + (SELECT count(*) FROM ` + table + `)::double precision
                    / (1 + (SELECT count(*) FROM ` + table + ` AS doc WHERE doc.search_tsv @@ plainto_tsquery('simple', term)))) AS weight
            FROM unnest(` + lexicalTermsExpression + `) AS term
        )
        `
}

/**
 * lexicalScoreExpression 给 lexical 打分：主体是 query lexeme 按 IDF 加权的覆盖率，ts_rank_cd 只在同覆盖率内拉开差距。
 */
func lexicalScoreExpression(column string) string {
	return `coalesce(
                (SELECT sum(weight) FROM query_terms WHERE ` + column + ` @@ plainto_tsquery('simple', term))
                / nullif((SELECT sum(weight) FROM query_terms), 0),
                0
            ) * (0.75 + 0.25 * ts_rank_cd(` + column + `, ` + lexicalQueryExpression + `, 32))`
}

func memorySearchColumns(scoreExpression string) string {
	return `
        'memory'::text AS kind, m.id, m.id AS memory_id, coalesce(m.source_id, ''),
        m.namespace, m.scope_type, m.scope_id,
        coalesce(m.device_code, ''), coalesce(m.installation_code, ''), coalesce(m.workspace_code, ''),
        m.memory_type, m.title, coalesce(m.summary, ''), m.content, m.metadata, m.tags,
        m.lifecycle_status, m.verification_state, m.confidence, m.evidence,
        coalesce(m.source_path, ''), coalesce(m.source_hash, ''), m.source_range,
        m.expires_at, m.version, m.updated_at, m.pinned,
        (` + scoreExpression + `)::double precision AS channel_score`
}

func sourceSearchColumns(scoreExpression string) string {
	return `
        'source_chunk'::text AS kind, c.id, ''::text AS memory_id, s.id AS source_id,
        s.namespace, s.scope_type, s.scope_id,
        coalesce(s.device_code, ''), coalesce(s.installation_code, ''), coalesce(s.workspace_code, ''),
        'artifact'::text AS memory_type,
        coalesce(nullif(s.relative_path, ''), s.original_absolute_path) AS title,
        ''::text AS summary,
        c.content, s.metadata, '{}'::text[] AS tags,
        s.lifecycle_status, 'supported'::text AS verification_state, 0.7::real AS confidence,
        jsonb_build_array(jsonb_build_object(
            'source_id', s.id, 'path', s.original_absolute_path, 'hash', s.content_hash,
            'start_line', c.start_line, 'end_line', c.end_line,
            'start_char', c.start_char, 'end_char', c.end_char
        )) AS evidence,
        s.original_absolute_path, s.content_hash,
        jsonb_build_object(
            'start_line', c.start_line, 'end_line', c.end_line,
            'start_char', c.start_char, 'end_char', c.end_char
        ) AS source_range,
        s.expires_at, s.generation AS version, s.updated_at, false AS pinned,
        (` + scoreExpression + `)::double precision AS channel_score`
}

type rowsScanner interface {
	Next() bool
	Scan(...any) error
	Err() error
}

func scanSearchCandidates(rows rowsScanner, channel string) ([]searchCandidate, error) {
	candidates := make([]searchCandidate, 0)
	for rows.Next() {
		var candidate searchCandidate
		var channelScore float64
		result := &candidate.Result
		if err := rows.Scan(
			&result.Kind,
			&result.ID,
			&result.MemoryID,
			&result.SourceID,
			&result.Namespace,
			&result.ScopeType,
			&result.ScopeID,
			&result.DeviceCode,
			&result.InstallationCode,
			&result.WorkspaceCode,
			&result.Type,
			&result.Title,
			&result.Summary,
			&result.Content,
			&result.Metadata,
			&result.Tags,
			&result.Status,
			&result.VerificationState,
			&result.Confidence,
			&result.Evidence,
			&result.SourcePath,
			&result.SourceHash,
			&result.SourceRange,
			&result.ExpiresAt,
			&result.Version,
			&candidate.UpdatedAt,
			&result.Pinned,
			&channelScore,
		); err != nil {
			return nil, WrapError(CodeInternal, "scan "+channel+" search candidate", err)
		}
		channelScore = finiteScore(channelScore)
		switch channel {
		case "exact":
			result.Score.Exact = channelScore
		case "substring":
			result.Score.Substring = channelScore
		case "lexical":
			result.Score.Lexical = channelScore
		case "semantic":
			result.Score.Semantic = clampScore(channelScore)
		}
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, WrapError(CodeInternal, "iterate "+channel+" search candidates", err)
	}

	return candidates, nil
}

func fuseCandidates(
	channels map[string][]searchCandidate,
	caller domain.CallerIdentity,
	retrievalMode string,
	scopeMode string,
	query string,
) []domain.SearchResult {
	merged := make(map[string]*searchCandidate)
	weights := map[string]float64{
		"exact":     4.0,
		"substring": 2.0,
		"lexical":   1.5,
		"semantic":  1.0,
	}
	for _, channel := range selectedChannels(retrievalMode) {
		candidates := channels[channel]
		for index, candidate := range candidates {
			key := candidate.Result.Kind + "\x00" + candidate.Result.ID + "\x00" + candidate.Result.SourceID
			current, exists := merged[key]
			if !exists {
				copy := candidate
				current = &copy
				merged[key] = current
			}
			mergeChannelScore(&current.Result.Score, candidate.Result.Score)
			current.Result.Score.RRF += weights[channel] / (rrfConstant + float64(index+1))
		}
	}

	candidates := make([]searchCandidate, 0, len(merged))
	for _, candidate := range merged {
		result := &candidate.Result
		decorateSearchResult(result, caller, scopeMode, query)
		result.Score.Relevance = retrievalRelevance(result.Score, retrievalMode)
		result.Score.RankingBoost = rankingBoost(*result, scopeMode)
		result.Score.Final = clampScore(result.Score.Relevance * (1 + result.Score.RankingBoost))
		candidates = append(candidates, *candidate)
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		left := candidates[i]
		right := candidates[j]
		if retrievalMode != "hybrid" && left.Result.Score.Relevance != right.Result.Score.Relevance {
			return left.Result.Score.Relevance > right.Result.Score.Relevance
		}
		if left.Result.Score.Final != right.Result.Score.Final {
			return left.Result.Score.Final > right.Result.Score.Final
		}
		if left.Result.Score.Relevance != right.Result.Score.Relevance {
			return left.Result.Score.Relevance > right.Result.Score.Relevance
		}
		if left.Result.Score.RRF != right.Result.Score.RRF {
			return left.Result.Score.RRF > right.Result.Score.RRF
		}
		if !left.UpdatedAt.Equal(right.UpdatedAt) {
			return left.UpdatedAt.After(right.UpdatedAt)
		}
		return candidateKey(left) < candidateKey(right)
	})

	results := make([]domain.SearchResult, len(candidates))
	for index, candidate := range candidates {
		results[index] = candidate.Result
	}

	return results
}

func mergeChannelScore(target *domain.ScoreBreakdown, source domain.ScoreBreakdown) {
	if finiteScore(source.Exact) > target.Exact {
		target.Exact = finiteScore(source.Exact)
	}
	if finiteScore(source.Substring) > target.Substring {
		target.Substring = finiteScore(source.Substring)
	}
	if finiteScore(source.Lexical) > target.Lexical {
		target.Lexical = finiteScore(source.Lexical)
	}
	if finiteScore(source.Semantic) > target.Semantic {
		target.Semantic = finiteScore(source.Semantic)
	}
}

func channelScore(score domain.ScoreBreakdown, channel string) float64 {
	switch channel {
	case "exact":
		return finiteScore(score.Exact)
	case "substring":
		return finiteScore(score.Substring)
	case "lexical":
		return finiteScore(score.Lexical)
	case "semantic":
		return finiteScore(score.Semantic)
	default:
		return 0
	}
}

func sortCandidatesByChannel(candidates []searchCandidate, channel string) {
	sort.SliceStable(candidates, func(i, j int) bool {
		leftScore := channelScore(candidates[i].Result.Score, channel)
		rightScore := channelScore(candidates[j].Result.Score, channel)
		if leftScore != rightScore {
			return leftScore > rightScore
		}
		if !candidates[i].UpdatedAt.Equal(candidates[j].UpdatedAt) {
			return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
		}
		return candidateKey(candidates[i]) < candidateKey(candidates[j])
	})
}

func candidateKey(candidate searchCandidate) string {
	return candidate.Result.Kind + "\x00" + candidate.Result.ID + "\x00" + candidate.Result.SourceID
}

func sourceTypeAllowed(types []string) bool {
	if len(types) == 0 {
		return true
	}
	for _, memoryType := range types {
		if memoryType == "artifact" {
			return true
		}
	}

	return false
}

func localityScore(result domain.SearchResult, caller domain.CallerIdentity) float64 {
	if result.ScopeType == domain.ScopeInstallation && result.ScopeID == caller.InstallationCode {
		return 100
	}
	if result.ScopeType == domain.ScopeDevice && result.ScopeID == caller.DeviceCode {
		return 80
	}
	if result.ScopeType == domain.ScopeWorkspace && result.ScopeID == caller.WorkspaceCode {
		return 60
	}
	if result.ScopeType == domain.ScopeProject {
		return 40
	}
	if result.ScopeType == domain.ScopeGlobal {
		return 20
	}

	return 0
}

func evidenceScore(raw json.RawMessage) float64 {
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) != nil {
		return 0
	}

	return float64(len(entries))
}

func rankVerification(state string) int {
	switch state {
	case "confirmed":
		return 4
	case "supported":
		return 3
	case "unverified":
		return 2
	case "contested":
		return 1
	default:
		return 0
	}
}

func decorateSearchResult(
	result *domain.SearchResult,
	caller domain.CallerIdentity,
	scopeMode string,
	query string,
) {
	result.Confidence = clampScore(result.Confidence)
	result.Score.Confidence = result.Confidence
	result.Score.Evidence = evidenceScore(result.Evidence)
	result.Score.Locality = localityScore(*result, caller)
	result.IsLocal = result.Score.Locality >= 60
	result.Snippet = makeSnippet(result.Content, query, 360)
	if result.Kind == "memory" {
		result.InferredClaims = extractInferredClaims(result.Content)
	}
}

func retrievalRelevance(score domain.ScoreBreakdown, retrievalMode string) float64 {
	switch retrievalMode {
	case "exact":
		return clampScore(score.Exact / 5.0)
	case "substring":
		return clampScore(score.Substring)
	case "lexical":
		return clampScore(score.Lexical)
	case "semantic":
		return clampScore(score.Semantic)
	case "hybrid":
		return hybridRelevance(score)
	default:
		return 0
	}
}

/**
 * hybridRelevance 把各路分数加权求和成 0～1 的相关度；exact 命中单独一档，排在所有非 exact 结果前面。
 */
func hybridRelevance(score domain.ScoreBreakdown) float64 {
	semantic := clampScore((score.Semantic - semanticFloor) / (semanticCeiling - semanticFloor))
	relevance := clampScore(
		semanticRelevanceWeight*semantic +
			lexicalRelevanceWeight*clampScore(score.Lexical) +
			substringRelevanceWeight*clampScore(score.Substring),
	)
	if score.Exact > 0 {
		return exactRelevanceFloor + (1-exactRelevanceFloor)*clampScore(score.Exact/5.0)
	}

	return exactRelevanceFloor * relevance
}

func rankingBoost(result domain.SearchResult, scopeMode string) float64 {
	verification := clampScore(float64(rankVerification(result.VerificationState)) / 4.0)
	evidence := clampScore(result.Score.Evidence / maxEvidenceQuality)
	quality := 0.5*result.Score.Confidence + 0.3*verification + 0.2*evidence
	boost := qualityWeight * clampScore(quality)
	if scopeMode == domain.SearchPreferLocal {
		boost += localityWeight * clampScore(result.Score.Locality/100.0)
	}
	if result.Pinned {
		boost += pinnedWeight
	}

	return clampScore(boost)
}

// truncatePerKind 讓 memory 與 source_chunk 各自最多 limit 筆，保留原本的排序
func truncatePerKind(results []domain.SearchResult, limit int) []domain.SearchResult {
	counts := make(map[string]int, 2)
	kept := make([]domain.SearchResult, 0, len(results))
	for _, result := range results {
		if counts[result.Kind] >= limit {
			continue
		}
		counts[result.Kind]++
		kept = append(kept, result)
	}

	return kept
}

// extractInferredClaims 把正文裡標了 [inferred] 的行抽出來，讓 recall 能把推論和實測分開看
func extractInferredClaims(content string) []string {
	claims := make([]string, 0)
	for _, line := range strings.Split(content, "\n") {
		if !strings.Contains(line, inferredMarker) {
			continue
		}
		line = strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(line), "-*>#| "))
		if utf8.RuneCountInString(line) > 200 {
			line = string([]rune(line)[:200]) + "…"
		}
		claims = append(claims, line)
		if len(claims) == 5 {
			break
		}
	}

	return claims
}

func filterByMinRelevance(
	results []domain.SearchResult,
	minimum *float64,
) []domain.SearchResult {
	if minimum == nil {
		return results
	}

	filtered := make([]domain.SearchResult, 0, len(results))
	for _, result := range results {
		if result.Score.Relevance >= *minimum {
			filtered = append(filtered, result)
		}
	}

	return filtered
}

func applySearchDetail(results []domain.SearchResult, detailLevel string) {
	if detailLevel == domain.SearchDetailFull {
		return
	}

	for index := range results {
		results[index].Content = ""
		results[index].Metadata = nil
		results[index].DeviceCode = ""
		results[index].InstallationCode = ""
		results[index].WorkspaceCode = ""
		results[index].SourceHash = ""
		if detailLevel == domain.SearchDetailCompact || detailLevel == domain.SearchDetailIndex {
			results[index].Evidence = nil
			results[index].SourcePath = ""
			results[index].SourceRange = nil
			// 分数明细只在 evidence / full 里给
			results[index].Score = domain.ScoreBreakdown{
				Relevance: results[index].Score.Relevance,
				Final:     results[index].Score.Final,
			}
		}
		if detailLevel == domain.SearchDetailIndex {
			results[index].Snippet = ""
		}
	}
}

func finiteScore(value float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0
	}

	return value
}

func clampScore(value float64) float64 {
	value = finiteScore(value)
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}

	return value
}

func makeSnippet(content, query string, maxRunes int) string {
	content = strings.TrimSpace(content)
	if utf8.RuneCountInString(content) <= maxRunes {
		return content
	}
	runes := []rune(content)
	start := 0
	if query != "" {
		lowerContent := strings.ToLower(content)
		position := strings.Index(lowerContent, strings.ToLower(query))
		if position >= 0 {
			start = utf8.RuneCountInString(content[:position]) - maxRunes/3
			if start < 0 {
				start = 0
			}
		}
	}
	end := start + maxRunes
	if end > len(runes) {
		end = len(runes)
		start = end - maxRunes
	}
	prefix := ""
	suffix := ""
	if start > 0 {
		prefix = "…"
	}
	if end < len(runes) {
		suffix = "…"
	}

	return prefix + string(runes[start:end]) + suffix
}
