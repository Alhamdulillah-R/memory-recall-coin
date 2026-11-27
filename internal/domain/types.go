package domain

import (
	"encoding/json"
	"time"
)

const (
	ScopeInstallation = "installation"
	ScopeDevice       = "device"
	ScopeWorkspace    = "workspace"
	ScopeProject      = "project"
	ScopeGlobal       = "global"
)

const (
	StatusActive     = "active"
	StatusSuperseded = "superseded"
	StatusRefuted    = "refuted"
	StatusExpired    = "expired"
	StatusDeleted    = "deleted"
)

const (
	SearchPreferLocal = "prefer_local"
	SearchLocalOnly   = "local_only"
	SearchProjectOnly = "project_only"
	SearchAllDevices  = "all_devices"
)

const (
	SearchDetailIndex    = "index"
	SearchDetailCompact  = "compact"
	SearchDetailEvidence = "evidence"
	SearchDetailFull     = "full"
)

const (
	NamespaceMatchExact   = "exact"
	NamespaceMatchSubtree = "subtree"
	NamespaceMatchAll     = "all"
)

const (
	NamespaceFormatFlat = "flat"
	NamespaceFormatTree = "tree"
)

// CallerIdentity describes the logical device, installation and workspace issuing a request.
type CallerIdentity struct {
	DeviceCode       string `json:"device_code,omitempty"`
	InstallationCode string `json:"installation_code,omitempty"`
	WorkspaceCode    string `json:"workspace_code,omitempty"`
	TailnetIdentity  string `json:"tailnet_identity,omitempty"`
	Actor            string `json:"actor,omitempty"`
	// SessionID 只由 caller 自述且不參與授權；一台機器上每個 agent session 一個值，用來把自己發的板上活動跟別人的分開。
	SessionID string `json:"session_id,omitempty"`
}

// Scope identifies where a memory is visible.
type Scope struct {
	Type string `json:"scope_type" jsonschema:"visibility scope: installation, device, workspace, project, or global"`
	ID   string `json:"scope_id,omitempty" jsonschema:"scope identifier; inferred from caller identity when omitted"`
}

// SourceRange identifies the original text range supporting a memory or chunk.
type SourceRange struct {
	StartLine int `json:"start_line,omitempty"`
	EndLine   int `json:"end_line,omitempty"`
	StartChar int `json:"start_char,omitempty"`
	EndChar   int `json:"end_char,omitempty"`
}

// Memory is the current authoritative version of a retained fact or artifact.
type Memory struct {
	ID                string          `json:"id"`
	Namespace         string          `json:"namespace"`
	ScopeType         string          `json:"scope_type"`
	ScopeID           string          `json:"scope_id,omitempty"`
	DeviceCode        string          `json:"device_code,omitempty"`
	InstallationCode  string          `json:"installation_code,omitempty"`
	WorkspaceCode     string          `json:"workspace_code,omitempty"`
	Type              string          `json:"type"`
	Title             string          `json:"title"`
	Summary           string          `json:"summary,omitempty"`
	Content           string          `json:"content"`
	Metadata          json.RawMessage `json:"metadata"`
	Tags              []string        `json:"tags"`
	Status            string          `json:"status"`
	VerificationState string          `json:"verification_state"`
	Confidence        float64         `json:"confidence"`
	Evidence          json.RawMessage `json:"evidence"`
	SourceID          string          `json:"source_id,omitempty"`
	SourcePath        string          `json:"source_path,omitempty"`
	SourceHash        string          `json:"source_hash,omitempty"`
	SourceRange       json.RawMessage `json:"source_range,omitempty"`
	ExpiresAt         *time.Time      `json:"expires_at,omitempty"`
	Pinned            bool            `json:"pinned,omitempty"`
	Version           int64           `json:"version"`
	SupersedesID      string          `json:"supersedes_id,omitempty"`
	CreatedBy         string          `json:"created_by"`
	UpdatedBy         string          `json:"updated_by"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
	ObservedAt        *time.Time      `json:"observed_at,omitempty"`
	// 只有 memory_put 會填：同 namespace 內標題或內容相近的既有 memory
	SimilarMemories []SimilarMemory `json:"similar_memories,omitempty"`
}

// SimilarMemory 是寫入時在同 namespace 找到的近似重複候選。
type SimilarMemory struct {
	ID                string    `json:"id"`
	Title             string    `json:"title"`
	Version           int64     `json:"version"`
	Status            string    `json:"status"`
	TitleSimilarity   float64   `json:"title_similarity"`
	ContentSimilarity float64   `json:"content_similarity"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// Revision stores the complete before and after snapshots for one mutation.
type Revision struct {
	ID             int64           `json:"id"`
	MemoryID       string          `json:"memory_id"`
	FromVersion    *int64          `json:"from_version,omitempty"`
	ToVersion      *int64          `json:"to_version,omitempty"`
	Operation      string          `json:"operation"`
	BeforeSnapshot json.RawMessage `json:"before_snapshot,omitempty"`
	AfterSnapshot  json.RawMessage `json:"after_snapshot,omitempty"`
	ChangedBy      string          `json:"changed_by"`
	ChangedAt      time.Time       `json:"changed_at"`
}

// Device describes a long-lived logical device.
type Device struct {
	DeviceCode           string    `json:"device_code"`
	DisplayName          string    `json:"display_name"`
	Status               string    `json:"status"`
	MergedIntoDeviceCode string    `json:"merged_into_device_code,omitempty"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// Installation describes one operating-system installation bound to a device.
type Installation struct {
	InstallationCode string    `json:"installation_code"`
	DeviceCode       string    `json:"device_code"`
	TailnetIdentity  string    `json:"tailnet_identity,omitempty"`
	Hostname         string    `json:"hostname,omitempty"`
	Status           string    `json:"status"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	LastSeenAt       time.Time `json:"last_seen_at"`
}

// HardwareSignal is transient registration material; raw values are never persisted.
type HardwareSignal struct {
	Type  string `json:"type" jsonschema:"signal type such as tpm_ek, smbios_uuid, baseboard_serial, bios_serial, disk_serial, hostname, or cpu"`
	Value string `json:"value" jsonschema:"raw local value; the server stores only an HMAC"`
}

// RegistrationResult is returned after resolving or creating a logical device.
type RegistrationResult struct {
	Device            Device        `json:"device"`
	Installation      Installation  `json:"installation"`
	MatchScore        int           `json:"match_score"`
	ClaimRequired     bool          `json:"claim_required"`
	ClaimCandidates   []DeviceMatch `json:"claim_candidates,omitempty"`
	IdentityPersisted bool          `json:"identity_persisted"`
}

// DeviceMatch reports a possible existing device identified by hardware signals.
type DeviceMatch struct {
	DeviceCode string `json:"device_code"`
	Score      int    `json:"score"`
}

// Source records one file uploaded from a client device.
type Source struct {
	ID                   string          `json:"id"`
	Namespace            string          `json:"namespace"`
	ScopeType            string          `json:"scope_type"`
	ScopeID              string          `json:"scope_id,omitempty"`
	DeviceCode           string          `json:"device_code,omitempty"`
	InstallationCode     string          `json:"installation_code,omitempty"`
	WorkspaceCode        string          `json:"workspace_code,omitempty"`
	OriginalAbsolutePath string          `json:"original_absolute_path"`
	RelativePath         string          `json:"relative_path,omitempty"`
	SourceURI            string          `json:"source_uri"`
	ContentHash          string          `json:"content_hash"`
	Size                 int64           `json:"size"`
	MTime                time.Time       `json:"mtime"`
	Parser               string          `json:"parser"`
	Generation           int64           `json:"generation"`
	Status               string          `json:"status"`
	Metadata             json.RawMessage `json:"metadata"`
	ExpiresAt            *time.Time      `json:"expires_at,omitempty"`
	CreatedAt            time.Time       `json:"created_at"`
	UpdatedAt            time.Time       `json:"updated_at"`
}

// ScoreBreakdown makes hybrid ranking inspectable by the caller.
type ScoreBreakdown struct {
	Exact        float64 `json:"exact,omitempty"`
	Substring    float64 `json:"substring,omitempty"`
	Lexical      float64 `json:"lexical,omitempty"`
	Semantic     float64 `json:"semantic,omitempty"`
	Confidence   float64 `json:"confidence,omitempty"`
	Evidence     float64 `json:"evidence,omitempty"`
	Locality     float64 `json:"locality,omitempty"`
	RRF          float64 `json:"rrf,omitempty"`
	Relevance    float64 `json:"relevance"`
	RankingBoost float64 `json:"ranking_boost,omitempty"`
	Final        float64 `json:"final"`
}

// SearchResult is a memory or source chunk returned by hybrid retrieval.
type SearchResult struct {
	Kind              string          `json:"kind"`
	ID                string          `json:"id"`
	MemoryID          string          `json:"memory_id,omitempty"`
	SourceID          string          `json:"source_id,omitempty"`
	Namespace         string          `json:"namespace"`
	ScopeType         string          `json:"scope_type"`
	ScopeID           string          `json:"scope_id,omitempty"`
	DeviceCode        string          `json:"device_code,omitempty"`
	InstallationCode  string          `json:"installation_code,omitempty"`
	WorkspaceCode     string          `json:"workspace_code,omitempty"`
	Type              string          `json:"type"`
	Title             string          `json:"title"`
	Summary           string          `json:"summary,omitempty"`
	Content           string          `json:"content,omitempty"`
	Snippet           string          `json:"snippet,omitempty"`
	Metadata          json.RawMessage `json:"metadata,omitempty"`
	Tags              []string        `json:"tags"`
	Status            string          `json:"status"`
	VerificationState string          `json:"verification_state"`
	Confidence        float64         `json:"confidence"`
	Evidence          json.RawMessage `json:"evidence,omitempty"`
	SourcePath        string          `json:"source_path,omitempty"`
	SourceHash        string          `json:"source_hash,omitempty"`
	SourceRange       json.RawMessage `json:"source_range,omitempty"`
	ExpiresAt         *time.Time      `json:"expires_at,omitempty"`
	Pinned            bool            `json:"pinned,omitempty"`
	Version           int64           `json:"version"`
	IsLocal           bool            `json:"is_local"`
	InferredClaims    []string        `json:"inferred_claims,omitempty"`
	Score             ScoreBreakdown  `json:"score"`
}

// SearchResponse contains fused results and channel diagnostics.
type SearchResponse struct {
	Results         []SearchResult   `json:"results"`
	Query           string           `json:"query"`
	Namespace       string           `json:"namespace"`
	NamespaceMatch  string           `json:"namespace_match"`
	ScopeMode       string           `json:"scope_mode"`
	DetailLevel     string           `json:"detail_level"`
	SemanticEnabled bool             `json:"semantic_enabled"`
	SemanticError   string           `json:"semantic_error,omitempty"`
	DurationMS      int64            `json:"duration_ms"`
	CandidateCounts map[string]int   `json:"candidate_counts"`
	ChannelMS       map[string]int64 `json:"channel_ms,omitempty"`
	NextCursor      string           `json:"next_cursor,omitempty"`
}

// MemoryListItem is one memory returned by filter-only browsing.
type MemoryListItem struct {
	ID                string          `json:"id"`
	SourceID          string          `json:"source_id,omitempty"`
	Namespace         string          `json:"namespace"`
	ScopeType         string          `json:"scope_type"`
	ScopeID           string          `json:"scope_id,omitempty"`
	DeviceCode        string          `json:"device_code,omitempty"`
	InstallationCode  string          `json:"installation_code,omitempty"`
	WorkspaceCode     string          `json:"workspace_code,omitempty"`
	Type              string          `json:"type"`
	Title             string          `json:"title"`
	Summary           string          `json:"summary,omitempty"`
	Content           string          `json:"content,omitempty"`
	Snippet           string          `json:"snippet,omitempty"`
	Metadata          json.RawMessage `json:"metadata,omitempty"`
	Tags              []string        `json:"tags"`
	Status            string          `json:"status"`
	VerificationState string          `json:"verification_state"`
	Confidence        float64         `json:"confidence"`
	Evidence          json.RawMessage `json:"evidence,omitempty"`
	SourcePath        string          `json:"source_path,omitempty"`
	SourceHash        string          `json:"source_hash,omitempty"`
	SourceRange       json.RawMessage `json:"source_range,omitempty"`
	ExpiresAt         *time.Time      `json:"expires_at,omitempty"`
	Pinned            bool            `json:"pinned,omitempty"`
	Version           int64           `json:"version"`
	IsLocal           bool            `json:"is_local"`
	InferredClaims    []string        `json:"inferred_claims,omitempty"`
}

// MemoryListResponse contains filter-only memory results without retrieval diagnostics.
type MemoryListResponse struct {
	Results        []MemoryListItem `json:"results"`
	Count          int              `json:"count"`
	Namespace      string           `json:"namespace"`
	NamespaceMatch string           `json:"namespace_match"`
	ScopeMode      string           `json:"scope_mode"`
	DetailLevel    string           `json:"detail_level"`
	DurationMS     int64            `json:"duration_ms"`
	NextCursor     string           `json:"next_cursor,omitempty"`
}

// NewMemoryListResponse converts a search response into the dedicated list contract.
func NewMemoryListResponse(response SearchResponse) MemoryListResponse {
	results := make([]MemoryListItem, len(response.Results))
	for index, result := range response.Results {
		results[index] = MemoryListItem{
			ID:                result.ID,
			SourceID:          result.SourceID,
			Namespace:         result.Namespace,
			ScopeType:         result.ScopeType,
			ScopeID:           result.ScopeID,
			DeviceCode:        result.DeviceCode,
			InstallationCode:  result.InstallationCode,
			WorkspaceCode:     result.WorkspaceCode,
			Type:              result.Type,
			Title:             result.Title,
			Summary:           result.Summary,
			Content:           result.Content,
			Snippet:           result.Snippet,
			Metadata:          result.Metadata,
			Tags:              result.Tags,
			Status:            result.Status,
			VerificationState: result.VerificationState,
			Confidence:        result.Confidence,
			Evidence:          result.Evidence,
			SourcePath:        result.SourcePath,
			SourceHash:        result.SourceHash,
			SourceRange:       result.SourceRange,
			ExpiresAt:         result.ExpiresAt,
			Pinned:            result.Pinned,
			Version:           result.Version,
			IsLocal:           result.IsLocal,
			InferredClaims:    result.InferredClaims,
		}
	}

	return MemoryListResponse{
		Results:        results,
		Count:          len(results),
		Namespace:      response.Namespace,
		NamespaceMatch: response.NamespaceMatch,
		ScopeMode:      response.ScopeMode,
		DetailLevel:    response.DetailLevel,
		DurationMS:     response.DurationMS,
		NextCursor:     response.NextCursor,
	}
}

// NamespaceSummary describes one namespace node and its direct or subtree counts.
type NamespaceSummary struct {
	Namespace          string     `json:"namespace"`
	Sequence           int64      `json:"sequence"`
	Parent             string     `json:"parent,omitempty"`
	Segment            string     `json:"segment"`
	Status             string     `json:"status"`
	DeletedAt          *time.Time `json:"deleted_at,omitempty"`
	ChildCount         int        `json:"child_count"`
	DirectMemoryCount  int64      `json:"direct_memory_count"`
	SubtreeMemoryCount int64      `json:"subtree_memory_count"`
	DirectSourceCount  int64      `json:"direct_source_count"`
	SubtreeSourceCount int64      `json:"subtree_source_count"`
}

// NamespaceCreateResult reports an explicit namespace creation or an existing active namespace.
type NamespaceCreateResult struct {
	Namespace string `json:"namespace"`
	Sequence  int64  `json:"sequence"`
	Parent    string `json:"parent,omitempty"`
	Segment   string `json:"segment"`
	Status    string `json:"status"`
	Created   bool   `json:"created"`
}

// NamespaceListResponse contains a bounded namespace tree rooted at Parent.
type NamespaceListResponse struct {
	Parent     string             `json:"parent"`
	Depth      int                `json:"depth"`
	Format     string             `json:"format"`
	Namespaces []NamespaceSummary `json:"namespaces,omitempty"`
	Tree       string             `json:"tree,omitempty"`
	Count      int                `json:"count"`
	NextCursor string             `json:"next_cursor,omitempty"`
}

// NamespaceDeleteCounts reports records affected or deleted by one namespace operation.
type NamespaceDeleteCounts struct {
	Namespaces           int64 `json:"namespaces"`
	DescendantNamespaces int64 `json:"descendant_namespaces"`
	Memories             int64 `json:"memories"`
	MemoryRevisions      int64 `json:"memory_revisions"`
	MemoryRelations      int64 `json:"memory_relations"`
	Sources              int64 `json:"sources"`
	SourceVersions       int64 `json:"source_versions"`
	Chunks               int64 `json:"chunks"`
	Embeddings           int64 `json:"embeddings"`
	EmbeddingJobs        int64 `json:"embedding_jobs"`
	IngestionRoots       int64 `json:"ingestion_roots"`
	IngestionJobs        int64 `json:"ingestion_jobs"`
	SourceContents       int64 `json:"source_contents"`
	IdempotencyRecords   int64 `json:"idempotency_records"`
	WatchRegistrations   int64 `json:"watch_registrations"`
}

// NamespaceDeleteResult reports a namespace deletion preview or completed cleanup.
type NamespaceDeleteResult struct {
	Namespace         string                `json:"namespace"`
	Recursive         bool                  `json:"recursive"`
	DryRun            bool                  `json:"dry_run"`
	Deleted           bool                  `json:"deleted"`
	RequiresRecursive bool                  `json:"requires_recursive"`
	Counts            NamespaceDeleteCounts `json:"counts"`
	AffectedWatchIDs  []string              `json:"affected_watch_ids,omitempty"`
	Warnings          []string              `json:"warnings,omitempty"`
}

// BoardMessage 是公共板 thread 裡的一則留言。
type BoardMessage struct {
	ID               string    `json:"id"`
	ThreadID         string    `json:"thread_id"`
	Body             string    `json:"body"`
	Author           string    `json:"author,omitempty"`
	Summary          string    `json:"summary,omitempty"`
	CreatedBy        string    `json:"created_by"`
	CreatedBySession string    `json:"created_by_session,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// BoardThread 是帶 namespace tag 的公共討論串，只有 open / resolved 兩態。
type BoardThread struct {
	ID               string         `json:"id"`
	Tags             []string       `json:"tags"`
	Status           string         `json:"status"`
	Resolution       string         `json:"resolution,omitempty"`
	ResolvedMemoryID string         `json:"resolved_memory_id,omitempty"`
	ResolvedBy       string         `json:"resolved_by,omitempty"`
	ResolvedAt       *time.Time     `json:"resolved_at,omitempty"`
	MessageCount     int            `json:"message_count"`
	CreatedBy        string         `json:"created_by"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
	Messages         []BoardMessage `json:"messages,omitempty"`
}

// BoardThreadHead 是 board_wait 回報的一條有新活動的 thread，只帶最後一則留言的摘要。
type BoardThreadHead struct {
	ID           string    `json:"id"`
	Tags         []string  `json:"tags"`
	MessageCount int       `json:"message_count"`
	UpdatedAt    time.Time `json:"updated_at"`
	LastAuthor   string    `json:"last_author,omitempty"`
	Summary      string    `json:"summary,omitempty"`
	Preview      string    `json:"preview"`
}

// BoardWaitResult 是一次 long-poll 的結果；Changed=false 時 Now 給下一輪當 since。
type BoardWaitResult struct {
	Changed bool              `json:"changed"`
	Since   time.Time         `json:"since"`
	Now     time.Time         `json:"now"`
	Threads []BoardThreadHead `json:"threads,omitempty"`
	Line    string            `json:"line,omitempty"`
}

// BoardTagCount 是一個 tag 底下還沒 resolve 的 thread 數。
type BoardTagCount struct {
	Tag          string    `json:"tag"`
	OpenThreads  int       `json:"open_threads"`
	LastActivity time.Time `json:"last_activity"`
}

// BoardCounts 是 SessionStart 用的一行摘要加上每 tag 明細。
type BoardCounts struct {
	Line      string          `json:"line"`
	TotalOpen int             `json:"total_open"`
	Counts    []BoardTagCount `json:"counts"`
}

// BoardReadResponse 回傳帶完整留言的 thread 清單。
type BoardReadResponse struct {
	Threads []BoardThread `json:"threads"`
	Count   int           `json:"count"`
}

// BoardResolveResult 回傳歸檔後的 thread 與升格出的 memory id。
type BoardResolveResult struct {
	Thread   BoardThread `json:"thread"`
	MemoryID string      `json:"memory_id,omitempty"`
}

// IngestedFile carries local file content to the central source index.
type IngestedFile struct {
	AbsolutePath string    `json:"absolute_path"`
	RelativePath string    `json:"relative_path,omitempty"`
	ContentHash  string    `json:"content_hash"`
	Content      string    `json:"content"`
	Size         int64     `json:"size"`
	MTime        time.Time `json:"mtime"`
	Parser       string    `json:"parser"`
}

// IngestionSummary reports one completed or scheduled path synchronization.
type IngestionSummary struct {
	IngestionID string   `json:"ingestion_id"`
	WatchID     string   `json:"watch_id,omitempty"`
	RootPath    string   `json:"root_path"`
	Status      string   `json:"status"`
	FilesSeen   int      `json:"files_seen"`
	Created     int      `json:"created"`
	Updated     int      `json:"updated"`
	Unchanged   int      `json:"unchanged"`
	Deleted     int      `json:"deleted"`
	Chunks      int      `json:"chunks"`
	Errors      []string `json:"errors,omitempty"`
	Watching    bool     `json:"watching"`
}

// SourceStatus reports source and embedding state for an ingestion path.
type SourceStatus struct {
	Sources           []Source `json:"sources"`
	Namespace         string   `json:"namespace"`
	NamespaceMatch    string   `json:"namespace_match"`
	PendingEmbeddings int      `json:"pending_embeddings"`
	FailedEmbeddings  int      `json:"failed_embeddings"`
}
