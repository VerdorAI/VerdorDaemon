package storage

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 导出用量回合台账与配额缓存仓储方法
// ==============================

var (
	_ contracts.UsageStore         = (*SQLiteStore)(nil)
	_ contracts.AccountUsageStore  = (*SQLiteStore)(nil)
	_ contracts.WindowedUsageStore = (*SQLiteStore)(nil)
)

const (
	maxOverviewTopModels   = 12          // 全量总览返回的高消耗模型排行条数上限
	maxOverviewTopProjects = 12          // 全量总览返回的高消耗项目排行条数上限
	maxProviderTopSessions = 5           // 单助手详情返回的高消耗会话排行条数上限
	freeChatProjectLabel   = "自由对话"      // 未绑定虚拟项目会话在排行榜中的展示名称
	minTimezoneOffsetMins  = -14 * 60    // 支持的最小客户端时区偏移（UTC-14）
	maxTimezoneOffsetMins  = 14 * 60     // 支持的最大客户端时区偏移（UTC+14）
)

// QueryUsageOverview 在单次只读事务内按时间下界（sinceUnixMs <= 0 表示全部）与客户端时区偏移（分钟）
// 聚合 usage_turn_ledger 的全量本地消耗统计、按智能体汇总、自然日趋势桶及 Top 12 模型/项目排行。
func (s *SQLiteStore) QueryUsageOverview(
	ctx context.Context,
	sinceUnixMs int64,
	tzOffsetMinutes int32,
) (*contracts.UsageOverviewAggregation, error) {
	return s.QueryUsageOverviewWindow(ctx, contracts.UsageWindowBounds{SinceUnixMs: sinceUnixMs}, tzOffsetMinutes)
}

// QueryUsageOverviewWindow 在单次只读事务内按左闭右开时间窗口 bounds 与客户端时区偏移聚合全量本地消耗统计与日/小时趋势桶（design/0056）。
func (s *SQLiteStore) QueryUsageOverviewWindow(
	ctx context.Context,
	bounds contracts.UsageWindowBounds,
	tzOffsetMinutes int32,
) (*contracts.UsageOverviewAggregation, error) {
	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin usage overview read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	query := `
SELECT
	l.session_id,
	l.provider_id,
	l.harness_kind,
	l.model_id,
	l.project_id,
	COALESCE(p.display_name, ''),
	l.input_tokens,
	l.output_tokens,
	l.cache_read_tokens,
	l.cache_write_tokens,
	l.thought_tokens,
	l.cost_usd,
	l.cost_source,
	l.recorded_unix_ms
FROM usage_turn_ledger l
LEFT JOIN projects p ON l.project_id != '' AND p.project_id = l.project_id`
	var (
		clauses []string
		args    []any
	)
	if bounds.SinceUnixMs > 0 {
		clauses = append(clauses, `l.recorded_unix_ms >= ?`)
		args = append(args, bounds.SinceUnixMs)
	}
	if bounds.UntilUnixMs > 0 {
		clauses = append(clauses, `l.recorded_unix_ms < ?`)
		args = append(args, bounds.UntilUnixMs)
	}
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, ` AND `)
	}

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query usage overview ledger: %w", err)
	}
	defer func() { _ = rows.Close() }()

	loc := fixedZoneFromOffsetMinutes(tzOffsetMinutes)

	summaryTotal := &corev1.UsageMetrics{}
	var (
		totalTurns       uint32
		hasEstimatedCost bool
		activeSessions   = make(map[string]struct{})
		activeProviders  = make(map[string]struct{})
	)

	type providerAcc struct {
		totals   *contracts.UsageProviderRangeTotals
		sessions map[string]struct{}
	}
	byProviderAcc := make(map[string]*providerAcc)

	dailyMap := make(map[string]*corev1.UsageDailyBucket)

	type modelKey struct {
		providerID string
		modelID    string
	}
	modelMap := make(map[modelKey]*corev1.ModelUsageRow)

	type projectAcc struct {
		row      *corev1.ProjectUsageRow
		sessions map[string]struct{}
	}
	projectMap := make(map[string]*projectAcc)

	for rows.Next() {
		var (
			sessionID    string
			rawProvider  string
			harnessKind  int32
			modelID      string
			projectID    string
			projectName  string
			inTok        int64
			outTok       int64
			cacheRead    int64
			cacheWrite   int64
			thoughtTok   int64
			costUSD      float64
			costSource   string
			recordedMs   int64
		)
		if scanErr := rows.Scan(
			&sessionID,
			&rawProvider,
			&harnessKind,
			&modelID,
			&projectID,
			&projectName,
			&inTok,
			&outTok,
			&cacheRead,
			&cacheWrite,
			&thoughtTok,
			&costUSD,
			&costSource,
			&recordedMs,
		); scanErr != nil {
			return nil, fmt.Errorf("scan usage overview ledger row: %w", scanErr)
		}

		uIn := clampNonNegativeUint64(inTok)
		uOut := clampNonNegativeUint64(outTok)
		uCacheRead := clampNonNegativeUint64(cacheRead)
		uCacheWrite := clampNonNegativeUint64(cacheWrite)
		uThought := clampNonNegativeUint64(thoughtTok)
		if costUSD < 0 {
			costUSD = 0
		}

		providerID := contracts.ResolveEffectiveProviderID(rawProvider, corev1.HarnessKind(harnessKind))
		isEstimated := strings.TrimSpace(costSource) == contracts.UsageCostSourceEstimated

		// 1. 全局摘要累加。
		addUsageMetrics(summaryTotal, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		totalTurns++
		if sessionID != "" {
			activeSessions[sessionID] = struct{}{}
		}
		if providerID != "" {
			activeProviders[providerID] = struct{}{}
		}
		if isEstimated {
			hasEstimatedCost = true
		}

		// 2. 按智能体汇总。
		pAcc, ok := byProviderAcc[providerID]
		if !ok {
			pAcc = &providerAcc{
				totals: &contracts.UsageProviderRangeTotals{
					ProviderID: providerID,
					Usage:      &corev1.UsageMetrics{},
				},
				sessions: make(map[string]struct{}),
			}
			byProviderAcc[providerID] = pAcc
		}
		addUsageMetrics(pAcc.totals.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		pAcc.totals.TurnCount++
		if sessionID != "" {
			pAcc.sessions[sessionID] = struct{}{}
		}

		// 3. 按客户端时区自然日或小时分桶。
		bucketFormat := "2006-01-02"
		if bounds.HourlyBuckets {
			bucketFormat = "2006-01-02T15:00"
		}
		dayKey := time.UnixMilli(recordedMs).In(loc).Format(bucketFormat)
		bucket, ok := dailyMap[dayKey]
		if !ok {
			bucket = &corev1.UsageDailyBucket{
				DayKey:     dayKey,
				Total:      &corev1.UsageMetrics{},
				ByProvider: make(map[string]*corev1.UsageMetrics),
			}
			dailyMap[dayKey] = bucket
		}
		addUsageMetrics(bucket.Total, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		bucket.TurnCount++
		provDay, ok := bucket.ByProvider[providerID]
		if !ok {
			provDay = &corev1.UsageMetrics{}
			bucket.ByProvider[providerID] = provDay
		}
		addUsageMetrics(provDay, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)

		// 4. 按 (provider_id, model_id) 聚合模型分布。
		mk := modelKey{providerID: providerID, modelID: strings.TrimSpace(modelID)}
		mRow, ok := modelMap[mk]
		if !ok {
			dispName, iconKey := fallbackProviderDisplay(usageLocaleOrLegacyZh(ctx), providerID)
			mRow = &corev1.ModelUsageRow{
				ProviderId:          providerID,
				ProviderDisplayName: dispName,
				IconKey:             iconKey,
				ModelId:             mk.modelID,
				Usage:               &corev1.UsageMetrics{},
			}
			modelMap[mk] = mRow
		}
		addUsageMetrics(mRow.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		mRow.TurnCount++
		if isEstimated {
			mRow.CostEstimated = true
		}

		// 5. 按项目聚合分布（空 project_id 归入「自由对话」）。
		pid := strings.TrimSpace(projectID)
		projAcc, ok := projectMap[pid]
		if !ok {
			dispName := resolveProjectDisplayName(usageLocaleOrLegacyZh(ctx), pid, projectName)
			projAcc = &projectAcc{
				row: &corev1.ProjectUsageRow{
					ProjectId:   pid,
					DisplayName: dispName,
					Usage:       &corev1.UsageMetrics{},
				},
				sessions: make(map[string]struct{}),
			}
			projectMap[pid] = projAcc
		}
		addUsageMetrics(projAcc.row.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		projAcc.row.TurnCount++
		if sessionID != "" {
			projAcc.sessions[sessionID] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate usage overview ledger rows: %w", err)
	}

	byProvider := make(map[string]*contracts.UsageProviderRangeTotals, len(byProviderAcc))
	for pid, acc := range byProviderAcc {
		acc.totals.SessionCount = uint32(len(acc.sessions))
		byProvider[pid] = acc.totals
	}

	dailyBuckets := make([]*corev1.UsageDailyBucket, 0, len(dailyMap))
	for _, b := range dailyMap {
		dailyBuckets = append(dailyBuckets, b)
	}
	sort.Slice(dailyBuckets, func(i, j int) bool {
		return dailyBuckets[i].DayKey < dailyBuckets[j].DayKey
	})

	topModels := make([]*corev1.ModelUsageRow, 0, len(modelMap))
	for _, m := range modelMap {
		topModels = append(topModels, m)
	}
	sortModelUsageRows(topModels)
	if len(topModels) > maxOverviewTopModels {
		topModels = topModels[:maxOverviewTopModels]
	}

	topProjects := make([]*corev1.ProjectUsageRow, 0, len(projectMap))
	for _, p := range projectMap {
		p.row.SessionCount = uint32(len(p.sessions))
		topProjects = append(topProjects, p.row)
	}
	sort.Slice(topProjects, func(i, j int) bool {
		ti, tj := usageTotalTokens(topProjects[i].Usage), usageTotalTokens(topProjects[j].Usage)
		if ti != tj {
			return ti > tj
		}
		if topProjects[i].Usage.CostUsd != topProjects[j].Usage.CostUsd {
			return topProjects[i].Usage.CostUsd > topProjects[j].Usage.CostUsd
		}
		if topProjects[i].TurnCount != topProjects[j].TurnCount {
			return topProjects[i].TurnCount > topProjects[j].TurnCount
		}
		return topProjects[i].ProjectId < topProjects[j].ProjectId
	})
	if len(topProjects) > maxOverviewTopProjects {
		topProjects = topProjects[:maxOverviewTopProjects]
	}

	return &contracts.UsageOverviewAggregation{
		Summary: &corev1.UsageLocalSummary{
			Total:            summaryTotal,
			CacheHitRate:     computeCacheHitRate(summaryTotal),
			TotalTurns:       totalTurns,
			ActiveSessions:   uint32(len(activeSessions)),
			ActiveProviders:  uint32(len(activeProviders)),
			HasEstimatedCost: hasEstimatedCost,
		},
		ByProvider:   byProvider,
		DailyBuckets: dailyBuckets,
		TopModels:    topModels,
		TopProjects:  topProjects,
	}, nil
}

// QueryProviderUsageDetail 在单次只读事务内聚合指定逻辑助手（providerID）在时间范围与时区偏移下的
// 汇总消耗、模型分布、Top 5 高消耗会话（左关联 sessions 与 projects）与每日趋势桶。
// 当 providerID 归一化后为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) QueryProviderUsageDetail(
	ctx context.Context,
	providerID string,
	sinceUnixMs int64,
	tzOffsetMinutes int32,
) (*contracts.ProviderUsageDetailAggregation, error) {
	return s.QueryProviderAccountUsageDetail(ctx, providerID, "", sinceUnixMs, tzOffsetMinutes)
}

// QueryProviderAccountUsageDetail 在单次只读事务内按逻辑助手与可选账号（accountID 为空聚合全助手）
// 聚合本地消耗总览、模型分布、Top 5 高消耗会话与每日趋势桶（design/0068）。
func (s *SQLiteStore) QueryProviderAccountUsageDetail(
	ctx context.Context,
	providerID string,
	accountID string,
	sinceUnixMs int64,
	tzOffsetMinutes int32,
) (*contracts.ProviderUsageDetailAggregation, error) {
	return s.QueryProviderAccountUsageDetailWindow(
		ctx,
		providerID,
		accountID,
		contracts.UsageWindowBounds{SinceUnixMs: sinceUnixMs},
		tzOffsetMinutes,
	)
}

// QueryProviderAccountUsageDetailWindow 在单次只读事务内按逻辑助手、可选账号与左闭右开时间窗口 bounds 聚合消耗明细与日/小时趋势桶（design/0056、design/0068）。
func (s *SQLiteStore) QueryProviderAccountUsageDetailWindow(
	ctx context.Context,
	providerID string,
	accountID string,
	bounds contracts.UsageWindowBounds,
	tzOffsetMinutes int32,
) (*contracts.ProviderUsageDetailAggregation, error) {
	normProvider := contracts.NormalizeProviderID(providerID)
	if normProvider == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	trimmedAccount := strings.TrimSpace(accountID)
	normAccount := ""
	if trimmedAccount != "" {
		normAccount = contracts.NormalizeAccountID(trimmedAccount)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin provider usage detail read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	query := `
SELECT
	l.session_id,
	l.model_id,
	COALESCE(NULLIF(l.project_id, ''), COALESCE(s.project_id, '')),
	COALESCE(p.display_name, ''),
	COALESCE(s.title, ''),
	COALESCE(s.model_id, ''),
	COALESCE(s.updated_unix_ms, 0),
	l.input_tokens,
	l.output_tokens,
	l.cache_read_tokens,
	l.cache_write_tokens,
	l.thought_tokens,
	l.cost_usd,
	l.cost_source,
	l.recorded_unix_ms
FROM usage_turn_ledger l
LEFT JOIN sessions s ON s.session_id = l.session_id
LEFT JOIN projects p
	ON COALESCE(NULLIF(l.project_id, ''), COALESCE(s.project_id, '')) != ''
	AND p.project_id = COALESCE(NULLIF(l.project_id, ''), COALESCE(s.project_id, ''))
WHERE l.provider_id = ?`
	args := []any{normProvider}
	if normAccount != "" {
		if normAccount == contracts.DefaultHarnessAccountID {
			query += ` AND (l.account_id = ? OR l.account_id = '')`
			args = append(args, contracts.DefaultHarnessAccountID)
		} else {
			query += ` AND l.account_id = ?`
			args = append(args, normAccount)
		}
	}
	if bounds.SinceUnixMs > 0 {
		query += ` AND l.recorded_unix_ms >= ?`
		args = append(args, bounds.SinceUnixMs)
	}
	if bounds.UntilUnixMs > 0 {
		query += ` AND l.recorded_unix_ms < ?`
		args = append(args, bounds.UntilUnixMs)
	}

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query provider usage detail (%s): %w", normProvider, err)
	}
	defer func() { _ = rows.Close() }()

	loc := fixedZoneFromOffsetMinutes(tzOffsetMinutes)
	dispName, iconKey := fallbackProviderDisplay(usageLocaleOrLegacyZh(ctx), normProvider)

	rangeTotals := &contracts.UsageProviderRangeTotals{
		ProviderID: normProvider,
		Usage:      &corev1.UsageMetrics{},
	}
	providerSessions := make(map[string]struct{})
	modelMap := make(map[string]*corev1.ModelUsageRow)
	dailyMap := make(map[string]*corev1.UsageDailyBucket)

	type sessionAcc struct {
		row           *corev1.TopUsageSessionRow
		hasSessionMod bool
		hasSessionUpd bool
		latestRecMs   int64
	}
	sessionMap := make(map[string]*sessionAcc)

	for rows.Next() {
		var (
			sessionID        string
			ledgerModelID    string
			effectiveProjID  string
			projectName      string
			sessionTitle     string
			sessionModelID   string
			sessionUpdatedMs int64
			inTok            int64
			outTok           int64
			cacheRead        int64
			cacheWrite       int64
			thoughtTok       int64
			costUSD          float64
			costSource       string
			recordedMs       int64
		)
		if scanErr := rows.Scan(
			&sessionID,
			&ledgerModelID,
			&effectiveProjID,
			&projectName,
			&sessionTitle,
			&sessionModelID,
			&sessionUpdatedMs,
			&inTok,
			&outTok,
			&cacheRead,
			&cacheWrite,
			&thoughtTok,
			&costUSD,
			&costSource,
			&recordedMs,
		); scanErr != nil {
			return nil, fmt.Errorf("scan provider usage detail row (%s): %w", normProvider, scanErr)
		}

		uIn := clampNonNegativeUint64(inTok)
		uOut := clampNonNegativeUint64(outTok)
		uCacheRead := clampNonNegativeUint64(cacheRead)
		uCacheWrite := clampNonNegativeUint64(cacheWrite)
		uThought := clampNonNegativeUint64(thoughtTok)
		if costUSD < 0 {
			costUSD = 0
		}
		isEstimated := strings.TrimSpace(costSource) == contracts.UsageCostSourceEstimated
		trimmedLedgerModel := strings.TrimSpace(ledgerModelID)

		// 1. 助手范围总计。
		addUsageMetrics(rangeTotals.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		rangeTotals.TurnCount++
		if sessionID != "" {
			providerSessions[sessionID] = struct{}{}
		}

		// 2. 模型分布。
		mRow, ok := modelMap[trimmedLedgerModel]
		if !ok {
			mRow = &corev1.ModelUsageRow{
				ProviderId:          normProvider,
				ProviderDisplayName: dispName,
				IconKey:             iconKey,
				ModelId:             trimmedLedgerModel,
				Usage:               &corev1.UsageMetrics{},
			}
			modelMap[trimmedLedgerModel] = mRow
		}
		addUsageMetrics(mRow.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		mRow.TurnCount++
		if isEstimated {
			mRow.CostEstimated = true
		}

		// 3. 高消耗会话聚合。
		sAcc, ok := sessionMap[sessionID]
		if !ok {
			trimmedSessModel := strings.TrimSpace(sessionModelID)
			sAcc = &sessionAcc{
				row: &corev1.TopUsageSessionRow{
					SessionId:     sessionID,
					Title:         sessionTitle,
					ProjectName:   resolveProjectDisplayName(usageLocaleOrLegacyZh(ctx), strings.TrimSpace(effectiveProjID), projectName),
					ModelId:       trimmedSessModel,
					Usage:         &corev1.UsageMetrics{},
					UpdatedUnixMs: sessionUpdatedMs,
				},
				hasSessionMod: trimmedSessModel != "",
				hasSessionUpd: sessionUpdatedMs > 0,
			}
			sessionMap[sessionID] = sAcc
		}
		addUsageMetrics(sAcc.row.Usage, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		if recordedMs >= sAcc.latestRecMs {
			sAcc.latestRecMs = recordedMs
			if !sAcc.hasSessionMod && trimmedLedgerModel != "" {
				sAcc.row.ModelId = trimmedLedgerModel
			}
			if !sAcc.hasSessionUpd && recordedMs > sAcc.row.UpdatedUnixMs {
				sAcc.row.UpdatedUnixMs = recordedMs
			}
		}

		// 4. 每日或每小时趋势桶。
		detailBucketFmt := "2006-01-02"
		if bounds.HourlyBuckets {
			detailBucketFmt = "2006-01-02T15:00"
		}
		dayKey := time.UnixMilli(recordedMs).In(loc).Format(detailBucketFmt)
		bucket, ok := dailyMap[dayKey]
		if !ok {
			bucket = &corev1.UsageDailyBucket{
				DayKey:     dayKey,
				Total:      &corev1.UsageMetrics{},
				ByProvider: make(map[string]*corev1.UsageMetrics),
			}
			dailyMap[dayKey] = bucket
		}
		addUsageMetrics(bucket.Total, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
		bucket.TurnCount++
		provDay, ok := bucket.ByProvider[normProvider]
		if !ok {
			provDay = &corev1.UsageMetrics{}
			bucket.ByProvider[normProvider] = provDay
		}
		addUsageMetrics(provDay, uIn, uOut, uCacheRead, uCacheWrite, uThought, costUSD)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate provider usage detail rows (%s): %w", normProvider, err)
	}

	rangeTotals.SessionCount = uint32(len(providerSessions))

	models := make([]*corev1.ModelUsageRow, 0, len(modelMap))
	for _, m := range modelMap {
		models = append(models, m)
	}
	sortModelUsageRows(models)

	topSessions := make([]*corev1.TopUsageSessionRow, 0, len(sessionMap))
	for _, acc := range sessionMap {
		topSessions = append(topSessions, acc.row)
	}
	sort.Slice(topSessions, func(i, j int) bool {
		ti, tj := usageTotalTokens(topSessions[i].Usage), usageTotalTokens(topSessions[j].Usage)
		if ti != tj {
			return ti > tj
		}
		if topSessions[i].UpdatedUnixMs != topSessions[j].UpdatedUnixMs {
			return topSessions[i].UpdatedUnixMs > topSessions[j].UpdatedUnixMs
		}
		return topSessions[i].SessionId < topSessions[j].SessionId
	})
	if len(topSessions) > maxProviderTopSessions {
		topSessions = topSessions[:maxProviderTopSessions]
	}

	dailyBuckets := make([]*corev1.UsageDailyBucket, 0, len(dailyMap))
	for _, b := range dailyMap {
		dailyBuckets = append(dailyBuckets, b)
	}
	sort.Slice(dailyBuckets, func(i, j int) bool {
		return dailyBuckets[i].DayKey < dailyBuckets[j].DayKey
	})

	return &contracts.ProviderUsageDetailAggregation{
		RangeTotals:  rangeTotals,
		Models:       models,
		TopSessions:  topSessions,
		DailyBuckets: dailyBuckets,
	}, nil
}

// UpsertQuotaCache 原子写入单个智能体账号的脱敏只读配额快照缓存（严禁包含任何凭据原文）。
// 当 provider_id 归一化为空或 snapshot_proto 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) UpsertQuotaCache(ctx context.Context, entry contracts.UsageQuotaCacheEntry) error {
	providerID := contracts.NormalizeProviderID(entry.ProviderID)
	if providerID == "" {
		return fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if len(entry.SnapshotProto) == 0 {
		return fmt.Errorf("%w: snapshot_proto is required", contracts.ErrInvalidArgument)
	}
	accountID := contracts.NormalizeAccountID(entry.AccountID)

	updatedMs := entry.UpdatedUnixMs
	if updatedMs <= 0 {
		updatedMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO usage_quota_cache (
	provider_id, account_id, snapshot_proto, fetched_at_unix_ms, cooldown_until_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(provider_id, account_id) DO UPDATE SET
	snapshot_proto = excluded.snapshot_proto,
	fetched_at_unix_ms = excluded.fetched_at_unix_ms,
	cooldown_until_unix_ms = excluded.cooldown_until_unix_ms,
	updated_unix_ms = excluded.updated_unix_ms`,
		providerID,
		accountID,
		entry.SnapshotProto,
		entry.FetchedAtUnixMs,
		entry.CooldownUntilUnixMs,
		updatedMs,
	); err != nil {
		return fmt.Errorf("upsert usage_quota_cache (%s/%s): %w", providerID, accountID, err)
	}
	return nil
}

// ListQuotaCache 按 (provider_id, account_id) 升序读取全部已落盘的脱敏配额快照缓存。
func (s *SQLiteStore) ListQuotaCache(ctx context.Context) ([]contracts.UsageQuotaCacheEntry, error) {
	rows, err := s.readPool().QueryContext(ctx, `
SELECT provider_id, account_id, snapshot_proto, fetched_at_unix_ms, cooldown_until_unix_ms, updated_unix_ms
FROM usage_quota_cache
ORDER BY provider_id ASC, account_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("list usage_quota_cache: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.UsageQuotaCacheEntry
	for rows.Next() {
		var (
			entry    contracts.UsageQuotaCacheEntry
			rawProto []byte
		)
		if scanErr := rows.Scan(
			&entry.ProviderID,
			&entry.AccountID,
			&rawProto,
			&entry.FetchedAtUnixMs,
			&entry.CooldownUntilUnixMs,
			&entry.UpdatedUnixMs,
		); scanErr != nil {
			return nil, fmt.Errorf("scan usage_quota_cache row: %w", scanErr)
		}
		entry.AccountID = contracts.NormalizeAccountID(entry.AccountID)
		entry.SnapshotProto = append([]byte(nil), rawProto...)
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate usage_quota_cache rows: %w", err)
	}
	return out, nil
}

// DeleteQuotaCache 清理指定逻辑助手与账号对应的配额缓存行（删除账号时调用）。
func (s *SQLiteStore) DeleteQuotaCache(ctx context.Context, providerID, accountID string) error {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	aid := contracts.NormalizeAccountID(accountID)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
DELETE FROM usage_quota_cache
WHERE provider_id = ? AND account_id = ?`, pid, aid); err != nil {
		return fmt.Errorf("delete usage_quota_cache (%s/%s): %w", pid, aid, err)
	}
	return nil
}

// CountSessionsByProviderAccount 统计历史绑定到指定引擎账号的会话总数，供账号删除前提醒用户。
func (s *SQLiteStore) CountSessionsByProviderAccount(ctx context.Context, providerID, accountID string) (uint32, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return 0, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	aid := contracts.NormalizeAccountID(accountID)

	var (
		count int64
		err   error
	)
	rdb := s.readPool()
	if aid == contracts.DefaultHarnessAccountID {
		err = rdb.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sessions
WHERE provider_id = ? AND (account_id = ? OR account_id = '')`, pid, aid).Scan(&count)
	} else {
		err = rdb.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sessions
WHERE provider_id = ? AND account_id = ?`, pid, aid).Scan(&count)
	}
	if err != nil {
		return 0, fmt.Errorf("count sessions by provider/account (%s/%s): %w", pid, aid, err)
	}
	if count < 0 {
		count = 0
	}
	return uint32(count), nil
}

// ==============================
// 私有回合台账写入与聚合辅助函数
// ==============================

// upsertUsageTurnLedgerTx 在调用方持有的 SQLite 写事务内原子写入或累加单回合台账记录。
// 同一 (session_id, turn_id) 收到多步增量（如多工具循环步骤）时按字段累加，与 sessions.usage_* 严格保持零误差。
func upsertUsageTurnLedgerTx(ctx context.Context, tx *sql.Tx, rec contracts.UsageLedgerRecord) error {
	costSource := normalizeCostSource(rec.CostSource, rec.CostUSD)
	providerID := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	accountID := contracts.NormalizeAccountID(rec.AccountID)
	_, err := tx.ExecContext(ctx, `
INSERT INTO usage_turn_ledger (
	session_id, turn_id, provider_id, account_id, harness_kind, model_provider, model_id, project_id,
	input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens,
	cost_usd, cost_source, recorded_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO UPDATE SET
	provider_id = CASE WHEN excluded.provider_id != '' THEN excluded.provider_id ELSE usage_turn_ledger.provider_id END,
	account_id = CASE WHEN excluded.account_id != '' THEN excluded.account_id ELSE usage_turn_ledger.account_id END,
	harness_kind = CASE WHEN excluded.harness_kind != 0 THEN excluded.harness_kind ELSE usage_turn_ledger.harness_kind END,
	model_provider = CASE WHEN excluded.model_provider != '' THEN excluded.model_provider ELSE usage_turn_ledger.model_provider END,
	model_id = CASE WHEN excluded.model_id != '' THEN excluded.model_id ELSE usage_turn_ledger.model_id END,
	project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE usage_turn_ledger.project_id END,
	input_tokens = usage_turn_ledger.input_tokens + excluded.input_tokens,
	output_tokens = usage_turn_ledger.output_tokens + excluded.output_tokens,
	cache_read_tokens = usage_turn_ledger.cache_read_tokens + excluded.cache_read_tokens,
	cache_write_tokens = usage_turn_ledger.cache_write_tokens + excluded.cache_write_tokens,
	thought_tokens = usage_turn_ledger.thought_tokens + excluded.thought_tokens,
	cost_usd = usage_turn_ledger.cost_usd + excluded.cost_usd,
	cost_source = CASE
		WHEN usage_turn_ledger.cost_source = 'reported' OR excluded.cost_source = 'reported' THEN 'reported'
		WHEN usage_turn_ledger.cost_source = 'estimated' OR excluded.cost_source = 'estimated' THEN 'estimated'
		ELSE 'unknown'
	END,
	recorded_unix_ms = CASE
		WHEN excluded.recorded_unix_ms > usage_turn_ledger.recorded_unix_ms THEN excluded.recorded_unix_ms
		ELSE usage_turn_ledger.recorded_unix_ms
	END`,
		rec.SessionID,
		rec.TurnID,
		providerID,
		accountID,
		int32(rec.HarnessKind),
		strings.TrimSpace(rec.ModelProvider),
		strings.TrimSpace(rec.ModelID),
		strings.TrimSpace(rec.ProjectID),
		int64(rec.InputTokens),
		int64(rec.OutputTokens),
		int64(rec.CacheReadTokens),
		int64(rec.CacheWriteTokens),
		int64(rec.ThoughtTokens),
		rec.CostUSD,
		costSource,
		rec.RecordedUnixMs,
	)
	return err
}

func hasNonZeroUsage(d *contracts.UsageTotals) bool {
	if d == nil {
		return false
	}
	return d.InputTokens > 0 ||
		d.OutputTokens > 0 ||
		d.CacheReadTokens > 0 ||
		d.CacheWriteTokens > 0 ||
		d.ThoughtTokens > 0 ||
		d.CostUSD > 0
}

func resolveUsageLedgerTurnID(
	event *contracts.StoredEvent,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
	sessionActiveTurnID string,
	nextSeq uint64,
) string {
	if event != nil {
		if tid := strings.TrimSpace(event.TurnID); tid != "" {
			return tid
		}
		if event.Frame != nil {
			if tid := strings.TrimSpace(event.Frame.GetTurnId()); tid != "" {
				return tid
			}
		}
	}
	if msg != nil {
		if tid := strings.TrimSpace(msg.TurnID); tid != "" {
			return tid
		}
	}
	if statusUpdate != nil && statusUpdate.ActiveTurnID != nil {
		if tid := strings.TrimSpace(*statusUpdate.ActiveTurnID); tid != "" {
			return tid
		}
	}
	if tid := strings.TrimSpace(sessionActiveTurnID); tid != "" {
		return tid
	}
	return fmt.Sprintf("seq:%d", nextSeq)
}

func resolveUsageLedgerRecordedMs(
	event *contracts.StoredEvent,
	statusUpdate *contracts.SessionStatusUpdate,
	now int64,
) int64 {
	if statusUpdate != nil && statusUpdate.UpdatedUnixMs > 0 {
		return statusUpdate.UpdatedUnixMs
	}
	if event != nil && event.TimestampUnixMs > 0 {
		return event.TimestampUnixMs
	}
	return now
}

func normalizeCostSource(raw string, costUSD float64) string {
	switch strings.TrimSpace(raw) {
	case contracts.UsageCostSourceReported:
		return contracts.UsageCostSourceReported
	case contracts.UsageCostSourceEstimated:
		return contracts.UsageCostSourceEstimated
	case contracts.UsageCostSourceUnknown:
		return contracts.UsageCostSourceUnknown
	default:
		if costUSD > 0 {
			return contracts.UsageCostSourceReported
		}
		return contracts.UsageCostSourceUnknown
	}
}

func fixedZoneFromOffsetMinutes(tzOffsetMinutes int32) *time.Location {
	mins := int(tzOffsetMinutes)
	if mins < minTimezoneOffsetMins {
		mins = minTimezoneOffsetMins
	} else if mins > maxTimezoneOffsetMins {
		mins = maxTimezoneOffsetMins
	}
	return time.FixedZone("local", mins*60)
}

func clampNonNegativeUint64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func addUsageMetrics(dst *corev1.UsageMetrics, in, out, cacheRead, cacheWrite, thought uint64, costUSD float64) {
	dst.InputTokens += in
	dst.OutputTokens += out
	dst.CacheReadTokens += cacheRead
	dst.CacheWriteTokens += cacheWrite
	dst.ThoughtTokens += thought
	dst.CostUsd += costUSD
}

func usageTotalTokens(u *corev1.UsageMetrics) uint64 {
	if u == nil {
		return 0
	}
	return u.InputTokens + u.OutputTokens + u.CacheReadTokens + u.CacheWriteTokens + u.ThoughtTokens
}

func computeCacheHitRate(u *corev1.UsageMetrics) float64 {
	if u == nil {
		return 0
	}
	denom := u.InputTokens + u.CacheReadTokens + u.CacheWriteTokens
	if denom == 0 {
		return 0
	}
	return float64(u.CacheReadTokens) / float64(denom)
}

func sortModelUsageRows(rows []*corev1.ModelUsageRow) {
	sort.Slice(rows, func(i, j int) bool {
		ti, tj := usageTotalTokens(rows[i].Usage), usageTotalTokens(rows[j].Usage)
		if ti != tj {
			return ti > tj
		}
		if rows[i].Usage.CostUsd != rows[j].Usage.CostUsd {
			return rows[i].Usage.CostUsd > rows[j].Usage.CostUsd
		}
		if rows[i].TurnCount != rows[j].TurnCount {
			return rows[i].TurnCount > rows[j].TurnCount
		}
		if rows[i].ProviderId != rows[j].ProviderId {
			return rows[i].ProviderId < rows[j].ProviderId
		}
		return rows[i].ModelId < rows[j].ModelId
	})
}

func usageLocaleOrLegacyZh(ctx context.Context) string {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc
	}
	if loc, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return loc
	}
	return i18n.LocaleZhCN
}

func resolveProjectDisplayName(locale, projectID, displayName string) string {
	if projectID == "" {
		if label := i18n.T(locale, "session.free_chat", nil); label != "" {
			return label
		}
		return freeChatProjectLabel
	}
	if trimmed := strings.TrimSpace(displayName); trimmed != "" {
		return trimmed
	}
	return projectID
}

func fallbackProviderDisplay(locale, providerID string) (displayName, iconKey string) {
	switch contracts.NormalizeProviderID(providerID) {
	case "claude-code":
		return "Claude Code", "claude"
	case "codex":
		return "Codex", "openai"
	case "antigravity":
		return "Antigravity", "google"
	case "gemini":
		return "Gemini CLI", "gemini"
	case "copilot":
		return "GitHub Copilot", "githubcopilot"
	case "bamboo":
		return "Bamboo", "bamboo"
	case "pi":
		return "Pi", "pi"
	case "opencode":
		return "OpenCode", "opencode"
	case "kimi":
		return "Kimi Code", "kimi"
	case "cursor":
		return "Cursor", "cursor"
	case "custom:legacy-acp":
		return "ACP", "acp"
	case "":
		return i18n.T(locale, "session.unknown_assistant", nil), ""
	default:
		norm := contracts.NormalizeProviderID(providerID)
		return norm, norm
	}
}
