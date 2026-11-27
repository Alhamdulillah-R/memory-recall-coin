package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Alhamdulillah-R/memory-recall-coin/internal/config"
	"github.com/Alhamdulillah-R/memory-recall-coin/internal/domain"
	"github.com/Alhamdulillah-R/memory-recall-coin/internal/service"
)

// evalCase 是一道检索题：查询加上应该被召回的 memory id。
type evalCase struct {
	ID         string   `json:"id"`
	Query      string   `json:"query"`
	Namespaces []string `json:"namespaces,omitempty"`
	Relevant   []string `json:"relevant"`
	Note       string   `json:"note,omitempty"`
}

// evalHit 是一条返回结果和它的分数明细。
type evalHit struct {
	ID       string                `json:"id"`
	Relevant bool                  `json:"relevant"`
	Score    domain.ScoreBreakdown `json:"score"`
}

// evalCaseResult 是一道题的作答结果。
type evalCaseResult struct {
	ID         string           `json:"id"`
	Query      string           `json:"query"`
	FirstRank  int              `json:"first_rank"`
	Found      int              `json:"found"`
	Relevant   int              `json:"relevant"`
	TopIDs     []string         `json:"top_ids"`
	Hits       []evalHit        `json:"hits"`
	DurationMS int64            `json:"duration_ms"`
	ChannelMS  map[string]int64 `json:"channel_ms"`
}

// evalSummary 是整套题的汇总指标。
type evalSummary struct {
	Cases      int              `json:"cases"`
	HitAt1     float64          `json:"hit_at_1"`
	HitAt3     float64          `json:"hit_at_3"`
	HitAt10    float64          `json:"hit_at_10"`
	RecallAt10 float64          `json:"recall_at_10"`
	MRR        float64          `json:"mrr"`
	P50MS      int64            `json:"p50_ms"`
	MaxMS      int64            `json:"max_ms"`
	Results    []evalCaseResult `json:"results"`
}

/**
 * runEval 直连数据库跑一套检索题，用 memory_recall 的参数作答并打印命中率与 MRR。
 */
func runEval(cfg config.Config, args []string) error {
	flags := flag.NewFlagSet("eval", flag.ContinueOnError)
	casesPath := flags.String("cases", "eval/recall-cases.json", "case file")
	outPath := flags.String("out", "", "write the JSON report here")
	limit := flags.Int("limit", 10, "results per query used for the metrics")
	depth := flags.Int("depth", 50, "results per query kept in the report")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *depth < *limit {
		return errors.New("depth must not be smaller than limit")
	}

	raw, err := os.ReadFile(*casesPath)
	if err != nil {
		return fmt.Errorf("read eval cases: %w", err)
	}
	var cases []evalCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		return fmt.Errorf("parse eval cases: %w", err)
	}
	if len(cases) == 0 {
		return errors.New("eval case file is empty")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	pool, err := openMigratedPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	provider, err := createEmbeddingProvider(cfg)
	if err != nil {
		return err
	}
	store := service.NewStore(pool, provider, service.StoreConfig{
		EmbeddingProviderName:  embeddingProviderIdentity(cfg),
		ChunkCharacters:        cfg.ChunkCharacters,
		ChunkOverlapCharacters: cfg.ChunkOverlapCharacters,
		Version:                version,
	})

	results := make([]evalCaseResult, 0, len(cases))
	for _, item := range cases {
		result, err := answerEvalCase(ctx, store, item, *limit, *depth)
		if err != nil {
			return fmt.Errorf("eval case %s: %w", item.ID, err)
		}
		results = append(results, result)
	}

	summary := summarizeEval(results, *limit)
	printEvalReport(summary)

	if *outPath == "" {
		return nil
	}
	report, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(*outPath, report, 0o644)
}

/**
 * answerEvalCase 对一道题按 memory_recall 的方式检索（memory 和 chunk 一起召回），只按 curated memory 计分。
 */
func answerEvalCase(
	ctx context.Context,
	store *service.Store,
	item evalCase,
	limit int,
	depth int,
) (evalCaseResult, error) {
	selectors := item.Namespaces
	if len(selectors) == 0 {
		selectors = []string{""}
	}

	startedAt := time.Now()
	ranked := make([]domain.SearchResult, 0, depth*len(selectors))
	channelDurations := make(map[string]int64)
	for _, namespace := range selectors {
		namespaceMatch := domain.NamespaceMatchSubtree
		if namespace == "" {
			namespaceMatch = domain.NamespaceMatchAll
		}

		response, err := store.SearchMemory(ctx, service.SearchMemoryInput{
			Namespace:      namespace,
			NamespaceMatch: namespaceMatch,
			Query:          item.Query,
			RetrievalMode:  "hybrid",
			ScopeMode:      domain.SearchAllDevices,
			DetailLevel:    domain.SearchDetailEvidence,
			Kinds:          []string{"memory", "source_chunk"},
			Limit:          depth,
			LimitPerKind:   true,
		})
		if err != nil {
			return evalCaseResult{}, err
		}
		if response.SemanticError != "" {
			return evalCaseResult{}, fmt.Errorf("semantic channel failed: %s", response.SemanticError)
		}
		ranked = append(ranked, response.Results...)
		for channel, milliseconds := range response.ChannelMS {
			channelDurations[channel] += milliseconds
		}
	}
	duration := time.Since(startedAt)

	// 多个 selector 时和 recall 一样按 final 合并
	slices.SortStableFunc(ranked, func(left, right domain.SearchResult) int {
		if left.Score.Final > right.Score.Final {
			return -1
		}
		if left.Score.Final < right.Score.Final {
			return 1
		}
		return 0
	})

	result := evalCaseResult{
		ID:         item.ID,
		Query:      item.Query,
		Relevant:   len(item.Relevant),
		TopIDs:     make([]string, 0, limit),
		DurationMS: duration.Milliseconds(),
		ChannelMS:  channelDurations,
	}
	seen := make(map[string]bool, depth)
	for _, candidate := range ranked {
		if candidate.Kind != "memory" || seen[candidate.ID] || len(result.Hits) == depth {
			continue
		}
		seen[candidate.ID] = true
		relevant := slices.Contains(item.Relevant, candidate.ID)
		result.Hits = append(result.Hits, evalHit{
			ID:       candidate.ID,
			Relevant: relevant,
			Score:    candidate.Score,
		})

		// 指标只算前 limit 条，后面的只留分数给调参看
		if len(result.TopIDs) == limit {
			continue
		}
		result.TopIDs = append(result.TopIDs, candidate.ID)
		if !relevant {
			continue
		}
		result.Found++
		if result.FirstRank == 0 {
			result.FirstRank = len(result.TopIDs)
		}
	}

	return result, nil
}

/**
 * summarizeEval 汇总 hit@k、recall@limit、MRR 和耗时。
 */
func summarizeEval(results []evalCaseResult, limit int) evalSummary {
	summary := evalSummary{
		Cases:   len(results),
		Results: results,
	}
	durations := make([]int64, 0, len(results))
	for _, result := range results {
		durations = append(durations, result.DurationMS)
		if result.FirstRank == 0 {
			continue
		}
		if result.FirstRank == 1 {
			summary.HitAt1++
		}
		if result.FirstRank <= 3 {
			summary.HitAt3++
		}
		if result.FirstRank <= limit {
			summary.HitAt10++
		}
		summary.MRR += 1 / float64(result.FirstRank)
		summary.RecallAt10 += float64(result.Found) / float64(max(1, min(result.Relevant, limit)))
	}

	count := float64(len(results))
	summary.HitAt1 /= count
	summary.HitAt3 /= count
	summary.HitAt10 /= count
	summary.RecallAt10 /= count
	summary.MRR /= count

	slices.Sort(durations)
	summary.P50MS = durations[len(durations)/2]
	summary.MaxMS = durations[len(durations)-1]

	return summary
}

/**
 * printEvalReport 打印逐题结果和汇总行。
 */
func printEvalReport(summary evalSummary) {
	writer := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "case\trank\tfound\tms\ttop3")
	for _, result := range summary.Results {
		rank := "-"
		if result.FirstRank > 0 {
			rank = fmt.Sprint(result.FirstRank)
		}
		top := result.TopIDs[:min(3, len(result.TopIDs))]
		fmt.Fprintf(
			writer,
			"%s\t%s\t%d/%d\t%d\t%s\n",
			result.ID,
			rank,
			result.Found,
			result.Relevant,
			result.DurationMS,
			strings.Join(top, " "),
		)
	}
	if err := writer.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, "[Warning] flush eval report:", err)
	}

	fmt.Printf(
		"cases=%d hit@1=%.3f hit@3=%.3f hit@10=%.3f recall@10=%.3f mrr=%.3f p50=%dms max=%dms\n",
		summary.Cases,
		summary.HitAt1,
		summary.HitAt3,
		summary.HitAt10,
		summary.RecallAt10,
		summary.MRR,
		summary.P50MS,
		summary.MaxMS,
	)
}
