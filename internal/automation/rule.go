package automation

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出时间规则校验、推进与预览入口
// ==============================

// ValidateTimeRule 严格校验定时触发规则（at / every / 严格五段式 cron + IANA 时区）。
// 当 minInterval <= 0 时默认采用 [contracts.DefaultAutomationPollInterval]；
// 若 now 非零，则对 at 规则额外要求触发时间严格晚于 now。
func ValidateTimeRule(rule contracts.AutomationTimeRule, now time.Time, minInterval time.Duration) error {
	if minInterval <= 0 {
		minInterval = contracts.DefaultAutomationPollInterval
	}
	loc, err := loadStrictIANATimezone(rule.Timezone)
	if err != nil {
		return err
	}

	kind := strings.TrimSpace(rule.Kind)
	switch kind {
	case contracts.AutomationTimeRuleAt:
		if rule.AtUnixMs <= 0 {
			return fmt.Errorf("%w: at rule requires positive at_unix_ms", contracts.ErrInvalidArgument)
		}
		if !now.IsZero() && rule.AtUnixMs <= now.UTC().UnixMilli() {
			return fmt.Errorf("%w: at rule timestamp must be in the future", contracts.ErrInvalidArgument)
		}
		return nil

	case contracts.AutomationTimeRuleEvery:
		if rule.EverySeconds == 0 {
			return fmt.Errorf("%w: every rule requires positive every_seconds", contracts.ErrInvalidArgument)
		}
		interval := time.Duration(rule.EverySeconds) * time.Second
		if interval < minInterval {
			return fmt.Errorf("%w: every interval %s is shorter than minimum poll interval %s",
				contracts.ErrInvalidArgument, interval, minInterval)
		}
		return nil

	case contracts.AutomationTimeRuleCron:
		spec, err := parseStrictFiveFieldCron(rule.CronExpr)
		if err != nil {
			return err
		}
		ref := now
		if ref.IsZero() {
			ref = time.Now().UTC()
		}
		if _, err := spec.nextAfter(ref.UTC(), loc); err != nil {
			return fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		return nil

	default:
		return fmt.Errorf("%w: unsupported time rule kind %q", contracts.ErrInvalidArgument, rule.Kind)
	}
}

// NextAfter 计算计划 sched 在指定时刻 after 之后严格晚于 after 的下一次 UTC 毫秒时间戳。
// 对于已过时的一次性 at 计划返回 0；签名直接匹配 [contracts.AutomationRepository.ClaimDueAutomationWork] 回调。
func NextAfter(sched contracts.AutomationSchedule, after time.Time) (int64, error) {
	rule, err := extractTimeRule(sched)
	if err != nil {
		return 0, err
	}
	anchorMs := sched.AnchorUnixMs
	if anchorMs <= 0 {
		anchorMs = sched.CreatedUnixMs
	}
	return NextTimeRuleAfter(rule, anchorMs, after)
}

// NextTimeRuleAfter 基于规则配置与锚点计算严格晚于 after 的下一次 UTC 毫秒时间戳（无下次返回 0）。
func NextTimeRuleAfter(rule contracts.AutomationTimeRule, anchorUnixMs int64, after time.Time) (int64, error) {
	if after.IsZero() {
		after = time.Now().UTC()
	} else {
		after = after.UTC()
	}
	afterMs := after.UnixMilli()

	loc, err := loadStrictIANATimezone(rule.Timezone)
	if err != nil {
		return 0, err
	}

	switch strings.TrimSpace(rule.Kind) {
	case contracts.AutomationTimeRuleAt:
		if rule.AtUnixMs <= 0 {
			return 0, fmt.Errorf("%w: at rule requires positive at_unix_ms", contracts.ErrInvalidArgument)
		}
		if rule.AtUnixMs > afterMs {
			return rule.AtUnixMs, nil
		}
		return 0, nil

	case contracts.AutomationTimeRuleEvery:
		if rule.EverySeconds == 0 {
			return 0, fmt.Errorf("%w: every rule requires positive every_seconds", contracts.ErrInvalidArgument)
		}
		intervalMs := int64(rule.EverySeconds) * 1000
		if intervalMs <= 0 {
			return 0, fmt.Errorf("%w: every_seconds overflow", contracts.ErrInvalidArgument)
		}
		anchor := anchorUnixMs
		if anchor <= 0 {
			anchor = afterMs
		}
		if afterMs < anchor {
			return anchor, nil
		}
		steps := (afterMs-anchor)/intervalMs + 1
		return anchor + steps*intervalMs, nil

	case contracts.AutomationTimeRuleCron:
		spec, err := parseStrictFiveFieldCron(rule.CronExpr)
		if err != nil {
			return 0, err
		}
		nextTime, err := spec.nextAfter(after, loc)
		if err != nil {
			return 0, err
		}
		return nextTime.UTC().UnixMilli(), nil

	default:
		return 0, fmt.Errorf("%w: unsupported time rule kind %q", contracts.ErrInvalidArgument, rule.Kind)
	}
}

// PreviewSchedule 校验时间规则并计算未来最多 count 次（默认 3 次）触发的 UTC 毫秒时间戳与对应时区偏移标签。
// 预览与实际运行共用完全相同的计算逻辑；夏令时春跳跳过不存在时刻，秋回拨按两个不同 UTC 瞬间分别输出并标明偏移。
func PreviewSchedule(rule contracts.AutomationTimeRule, now time.Time, count int) contracts.AutomationSchedulePreview {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if count <= 0 {
		count = contracts.DefaultAutomationPreviewCount
	}
	if count > 20 {
		count = 20
	}

	if err := ValidateTimeRule(rule, now, contracts.DefaultAutomationPollInterval); err != nil {
		return contracts.AutomationSchedulePreview{
			Valid:        false,
			ErrorMessage: err.Error(),
		}
	}

	loc, err := loadStrictIANATimezone(rule.Timezone)
	if err != nil {
		return contracts.AutomationSchedulePreview{
			Valid:        false,
			ErrorMessage: err.Error(),
		}
	}

	upcoming := make([]int64, 0, count)
	offsets := make([]string, 0, count)
	cursor := now
	anchorMs := now.UnixMilli()

	for i := 0; i < count; i++ {
		nextMs, calcErr := NextTimeRuleAfter(rule, anchorMs, cursor)
		if calcErr != nil {
			if len(upcoming) == 0 {
				return contracts.AutomationSchedulePreview{
					Valid:        false,
					ErrorMessage: calcErr.Error(),
				}
			}
			break
		}
		if nextMs <= 0 {
			break
		}
		upcoming = append(upcoming, nextMs)
		localTime := time.UnixMilli(nextMs).In(loc)
		offsets = append(offsets, localTime.Format("-07:00"))
		cursor = time.UnixMilli(nextMs).UTC()
	}

	return contracts.AutomationSchedulePreview{
		Valid:           true,
		UpcomingUnixMs:  upcoming,
		TimezoneOffsets: offsets,
	}
}

// ==============================
// 私有严格五段式 Cron 解析与夏令时精确步进
// ==============================

type cronBitset struct {
	bits uint64
	wild bool
}

func (b *cronBitset) set(v int) {
	b.bits |= 1 << uint(v)
}

func (b cronBitset) has(v int) bool {
	if v < 0 || v >= 64 {
		return false
	}
	return (b.bits & (1 << uint(v))) != 0
}

func (b cronBitset) nextAfter(cur, max int) int {
	for v := cur + 1; v <= max; v++ {
		if b.has(v) {
			return v
		}
	}
	return -1
}

type cronSpec struct {
	minutes cronBitset // 0..59
	hours   cronBitset // 0..23
	dom     cronBitset // 1..31
	months  cronBitset // 1..12
	dow     cronBitset // 0..6 (0=Sunday)
}

var cronMonthNames = map[string]int{
	"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
	"JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

var cronDOWNames = map[string]int{
	"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6,
}

func loadStrictIANATimezone(tz string) (*time.Location, error) {
	trimmed := strings.TrimSpace(tz)
	if trimmed == "" {
		return time.UTC, nil
	}
	if strings.EqualFold(trimmed, "local") {
		return nil, fmt.Errorf("%w: timezone %q is not an explicit IANA timezone", contracts.ErrInvalidArgument, trimmed)
	}
	loc, err := time.LoadLocation(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid IANA timezone %q: %v", contracts.ErrInvalidArgument, trimmed, err)
	}
	return loc, nil
}

func extractTimeRule(sched contracts.AutomationSchedule) (contracts.AutomationTimeRule, error) {
	if sched.TriggerConfig.Time != nil {
		rule := *sched.TriggerConfig.Time
		if strings.TrimSpace(rule.Timezone) == "" && strings.TrimSpace(sched.Timezone) != "" {
			rule.Timezone = sched.Timezone
		}
		if strings.TrimSpace(rule.CronExpr) == "" && rule.Kind == contracts.AutomationTimeRuleCron && strings.TrimSpace(sched.RuleExpr) != "" {
			rule.CronExpr = sched.RuleExpr
		}
		return rule, nil
	}
	if strings.TrimSpace(sched.RuleExpr) != "" {
		return contracts.AutomationTimeRule{
			Kind:     contracts.AutomationTimeRuleCron,
			CronExpr: sched.RuleExpr,
			Timezone: sched.Timezone,
		}, nil
	}
	return contracts.AutomationTimeRule{}, fmt.Errorf("%w: schedule %q has no time rule configuration", contracts.ErrInvalidArgument, sched.ScheduleID)
}

func parseStrictFiveFieldCron(expr string) (cronSpec, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return cronSpec{}, fmt.Errorf("%w: cron expression cannot be empty", contracts.ErrInvalidArgument)
	}
	if strings.HasPrefix(trimmed, "@") {
		return cronSpec{}, fmt.Errorf("%w: cron descriptors (%q) are not supported; use 5-field cron", contracts.ErrInvalidArgument, trimmed)
	}
	upper := strings.ToUpper(trimmed)
	if strings.Contains(upper, "CRON_TZ=") || strings.HasPrefix(upper, "TZ=") {
		return cronSpec{}, fmt.Errorf("%w: inline timezone prefix is forbidden; set timezone field separately", contracts.ErrInvalidArgument)
	}

	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return cronSpec{}, fmt.Errorf("%w: cron expression must have exactly 5 fields (minute hour dom month dow), got %d",
			contracts.ErrInvalidArgument, len(fields))
	}

	minSet, err := parseCronField(fields[0], 0, 59, nil, false)
	if err != nil {
		return cronSpec{}, fmt.Errorf("%w: invalid cron minute field %q: %v", contracts.ErrInvalidArgument, fields[0], err)
	}
	hourSet, err := parseCronField(fields[1], 0, 23, nil, false)
	if err != nil {
		return cronSpec{}, fmt.Errorf("%w: invalid cron hour field %q: %v", contracts.ErrInvalidArgument, fields[1], err)
	}
	domSet, err := parseCronField(fields[2], 1, 31, nil, false)
	if err != nil {
		return cronSpec{}, fmt.Errorf("%w: invalid cron day-of-month field %q: %v", contracts.ErrInvalidArgument, fields[2], err)
	}
	monthSet, err := parseCronField(fields[3], 1, 12, cronMonthNames, false)
	if err != nil {
		return cronSpec{}, fmt.Errorf("%w: invalid cron month field %q: %v", contracts.ErrInvalidArgument, fields[3], err)
	}
	dowSet, err := parseCronField(fields[4], 0, 7, cronDOWNames, true)
	if err != nil {
		return cronSpec{}, fmt.Errorf("%w: invalid cron day-of-week field %q: %v", contracts.ErrInvalidArgument, fields[4], err)
	}

	return cronSpec{
		minutes: minSet,
		hours:   hourSet,
		dom:     domSet,
		months:  monthSet,
		dow:     dowSet,
	}, nil
}

func parseCronField(field string, minVal, maxVal int, names map[string]int, wrapSevenToZero bool) (cronBitset, error) {
	if field == "" {
		return cronBitset{}, fmt.Errorf("empty field")
	}
	var bs cronBitset
	if field == "*" {
		bs.wild = true
		for v := minVal; v <= maxVal; v++ {
			bs.set(normalizeCronVal(v, wrapSevenToZero))
		}
		return bs, nil
	}

	parts := strings.Split(field, ",")
	for _, part := range parts {
		if part == "" {
			return cronBitset{}, fmt.Errorf("empty list entry")
		}
		step := 1
		rangeExpr := part
		if strings.Contains(part, "/") {
			slashParts := strings.Split(part, "/")
			if len(slashParts) != 2 || slashParts[0] == "" || slashParts[1] == "" {
				return cronBitset{}, fmt.Errorf("invalid step expression %q", part)
			}
			parsedStep, err := strconv.Atoi(slashParts[1])
			if err != nil || parsedStep <= 0 {
				return cronBitset{}, fmt.Errorf("step must be positive integer in %q", part)
			}
			step = parsedStep
			rangeExpr = slashParts[0]
		}

		var start, end int
		switch {
		case rangeExpr == "*":
			start = minVal
			end = maxVal
			if wrapSevenToZero {
				end = 6
			}
		case strings.Contains(rangeExpr, "-"):
			bounds := strings.Split(rangeExpr, "-")
			if len(bounds) != 2 || bounds[0] == "" || bounds[1] == "" {
				return cronBitset{}, fmt.Errorf("invalid range %q", rangeExpr)
			}
			var err error
			start, err = parseCronAtom(bounds[0], minVal, maxVal, names)
			if err != nil {
				return cronBitset{}, err
			}
			end, err = parseCronAtom(bounds[1], minVal, maxVal, names)
			if err != nil {
				return cronBitset{}, err
			}
			if start > end {
				return cronBitset{}, fmt.Errorf("range start %d exceeds end %d", start, end)
			}
		default:
			val, err := parseCronAtom(rangeExpr, minVal, maxVal, names)
			if err != nil {
				return cronBitset{}, err
			}
			start = val
			if strings.Contains(part, "/") {
				end = maxVal
				if wrapSevenToZero {
					end = 6
				}
			} else {
				end = val
			}
		}

		for v := start; v <= end; v += step {
			bs.set(normalizeCronVal(v, wrapSevenToZero))
		}
	}

	if bs.bits == 0 {
		return cronBitset{}, fmt.Errorf("no values matched")
	}
	return bs, nil
}

func parseCronAtom(tok string, minVal, maxVal int, names map[string]int) (int, error) {
	if names != nil {
		if v, ok := names[strings.ToUpper(tok)]; ok {
			return v, nil
		}
	}
	v, err := strconv.Atoi(tok)
	if err != nil {
		return 0, fmt.Errorf("invalid token %q", tok)
	}
	if v < minVal || v > maxVal {
		return 0, fmt.Errorf("value %d out of range [%d..%d]", v, minVal, maxVal)
	}
	return v, nil
}

func normalizeCronVal(v int, wrapSevenToZero bool) int {
	if wrapSevenToZero && v == 7 {
		return 0
	}
	return v
}

func (c cronSpec) matchesDay(local time.Time) bool {
	domMatch := c.dom.has(local.Day())
	dowMatch := c.dow.has(int(local.Weekday()))
	// 标准 Vixie Cron 语义：当 dom 与 dow 均非通配符时取并集，否则取交集。
	if !c.dom.wild && !c.dow.wild {
		return domMatch || dowMatch
	}
	return domMatch && dowMatch
}

// nextAfter 按 UTC 分钟线向前搜索严格晚于 after 且在 loc 时区满足全部 5 段条件的最近瞬间。
// 通过偏移量不变性探测加速跨越非匹配月份、日期、小时与分钟；遇夏令时跳变边界自动退回逐分钟扫描，
// 保证春跳不存在时刻绝不误补、秋回拨两个同名本地时刻按不同 UTC 瞬间逐一命中。
func (c cronSpec) nextAfter(after time.Time, loc *time.Location) (time.Time, error) {
	cur := after.UTC().Truncate(time.Minute).Add(time.Minute)
	maxTime := cur.AddDate(5, 0, 0)

	for !cur.After(maxTime) {
		local := cur.In(loc)

		if !c.months.has(int(local.Month())) {
			nextMonthStart := time.Date(local.Year(), local.Month()+1, 1, 0, 0, 0, 0, loc)
			jump := nextMonthStart.UTC().Add(-3 * time.Hour).Truncate(time.Minute)
			if jump.After(cur) {
				cur = jump
				continue
			}
			cur = cur.Add(time.Minute)
			continue
		}

		if !c.matchesDay(local) {
			nextDayStart := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc)
			jump := nextDayStart.UTC().Add(-3 * time.Hour).Truncate(time.Minute)
			if jump.After(cur) {
				cur = jump
				continue
			}
			cur = cur.Add(time.Minute)
			continue
		}

		if !c.hours.has(local.Hour()) {
			remMins := 60 - local.Minute()
			if remMins > 1 {
				_, offNow := local.Zone()
				probe := cur.Add(time.Duration(remMins-1) * time.Minute)
				_, offEnd := probe.In(loc).Zone()
				if offNow == offEnd {
					cur = cur.Add(time.Duration(remMins) * time.Minute)
					continue
				}
			}
			cur = cur.Add(time.Minute)
			continue
		}

		if !c.minutes.has(local.Minute()) {
			nextMin := c.minutes.nextAfter(local.Minute(), 59)
			var span int
			if nextMin >= 0 {
				span = nextMin - local.Minute()
			} else {
				span = 60 - local.Minute()
			}
			if span > 1 {
				_, offNow := local.Zone()
				probe := cur.Add(time.Duration(span-1) * time.Minute)
				_, offEnd := probe.In(loc).Zone()
				if offNow == offEnd {
					cur = cur.Add(time.Duration(span) * time.Minute)
					continue
				}
			}
			cur = cur.Add(time.Minute)
			continue
		}

		return cur, nil
	}

	return time.Time{}, fmt.Errorf("cron expression produces no upcoming occurrence within 5 years")
}
