package model

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

const RequestOriginsSampleLimit = 50000

// BeforeCreate covers ordinary writes and satellite imports alike. The private
// projection is always derived locally from the authoritative stored metadata.
func (log *Log) BeforeCreate(_ *gorm.DB) error {
	host := ""
	var metadata map[string]common.RawMessage
	if common.UnmarshalJsonStr(log.Other, &metadata) == nil {
		for _, key := range []string{"root_info", "admin_info"} {
			var scope map[string]common.RawMessage
			if common.Unmarshal(metadata[key], &scope) == nil && common.Unmarshal(scope["ingress_host"], &host) == nil && host != "" {
				break
			}
			host = ""
		}
	}
	log.IngressHost = &host
	return nil
}

type RequestOriginBackfillCursor struct {
	ID        int
	CreatedAt int64
	RequestID string
}

// BackfillRequestOriginIngressHosts projects a bounded batch of historical
// model logs. It never reads bodies into the process or changes billing facts.
// A start/end window lets deployment prepare recent map data before admitting
// traffic; zero bounds let the background worker finish the remaining history.
func BackfillRequestOriginIngressHosts(ctx context.Context, start, end int64, before *RequestOriginBackfillCursor, limit int) (int, *RequestOriginBackfillCursor, error) {
	db := LOG_DB.WithContext(ctx)
	query := db.Model(&Log{}).Where("ingress_host IS NULL AND type IN ?", []int{LogTypeConsume, LogTypeError})
	if start > 0 {
		query = query.Where("created_at >= ?", start)
	}
	if end > 0 {
		query = query.Where("created_at <= ?", end)
	}
	if before != nil {
		query = query.Where("created_at < ? OR (created_at = ? AND (id < ? OR (id = ? AND COALESCE(request_id, '') < ?)))", before.CreatedAt, before.CreatedAt, before.ID, before.ID, before.RequestID)
	}
	var rows []RequestOriginBackfillCursor
	if err := query.Select("id, created_at, request_id").Order("created_at DESC, id DESC, request_id DESC").Limit(min(max(limit, 1), 256)).Scan(&rows).Error; err != nil || len(rows) == 0 {
		return 0, nil, err
	}
	ids := make([]int, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	projection := "COALESCE(" + legacyLogIngressHostSQL() + ", '')"
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		// Historical ClickHouse rows can share id=0. Match their full log
		// identity, and derive each value in the database rather than a CASE
		// keyed only by ID which could overwrite another request's Host.
		conditions := make([]string, len(rows))
		args := make([]any, 0, len(rows)*3)
		for i, row := range rows {
			conditions[i] = "(id = ? AND created_at = ? AND request_id = ?)"
			args = append(args, row.ID, row.CreatedAt, row.RequestID)
		}
		projection = strings.ReplaceAll(projection, "logs.other", "other")
		if err := db.Exec("ALTER TABLE logs UPDATE ingress_host = "+projection+" WHERE ingress_host IS NULL AND type IN (2, 5) AND ("+strings.Join(conditions, " OR ")+") SETTINGS mutations_sync = 1", args...).Error; err != nil {
			return 0, nil, err
		}
		return len(rows), &rows[len(rows)-1], nil
	}
	if err := db.Model(&Log{}).Where("id IN ? AND ingress_host IS NULL", ids).
		UpdateColumn("ingress_host", gorm.Expr(projection)).Error; err != nil {
		return 0, nil, err
	}
	return len(rows), &rows[len(rows)-1], nil
}

// WarmRequestOriginIngressHosts keeps legacy fallback off the regular map path.
// Each batch commits separately, so cancellation and restart resume at NULLs.
func WarmRequestOriginIngressHosts(ctx context.Context) {
	var refresh <-chan time.Time
	var latest int
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) && !common.IsSatellite() {
		latest = warmRecentOriginNodes(ctx, 0)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		refresh = ticker.C
	}
	var cursor *RequestOriginBackfillCursor
	var start int64
	for {
		batchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		count, next, err := BackfillRequestOriginIngressHosts(batchCtx, start, 0, cursor, 192)
		cancel()
		wait := 250 * time.Millisecond
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			common.SysError(common.LogText("request origin Host projection batch failed"))
			wait = time.Minute
		} else {
			cursor = next
			if count == 0 {
				// After the first keyset pass, only revisit the recent window for
				// late commits from an old writer during a rolling release.
				start = time.Now().Unix() - 86400
				wait = time.Minute
			}
		}
		timer := time.NewTimer(wait)
	waitForBatch:
		for {
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-refresh:
				latest = warmRecentOriginNodes(ctx, latest)
			case <-timer.C:
				break waitForBatch
			}
		}
	}
}

// RequestOriginRow is deliberately limited to the columns needed for GeoIP;
// request bodies, credentials and billing metadata never enter this query.
type RequestOriginRow struct {
	Id          int
	UserId      int
	Ip          string
	CreatedAt   int64
	RequestId   string
	IngressHost string
	NodeName    string
	RowVersion  int64 `json:"-"`
}

// PostgreSQL parsing the full log metadata for every refresh dominates the
// map read. Cache only the processor name, never IPs, users or query results.
// xmin changes on UPDATE, even if the request ID and timestamp do not.
type originNodeEntry struct {
	ID         int
	RowVersion int64
	NodeName   string
}

var originNodes struct {
	sync.RWMutex
	db    *gorm.DB
	slots []originNodeEntry
}

const originNodeVersion = "logs.xmin::text::bigint AS row_version"

func rememberOriginNodes(entries []originNodeEntry) {
	originNodes.Lock()
	defer originNodes.Unlock()
	if originNodes.db != LOG_DB {
		originNodes.db = LOG_DB
		originNodes.slots = make([]originNodeEntry, 2*RequestOriginsSampleLimit)
	}
	for _, entry := range entries {
		if entry.ID > 0 && len(entry.NodeName) <= 128 {
			originNodes.slots[entry.ID%len(originNodes.slots)] = entry
		}
	}
}

// Only warm additions after the initial map window. The high-water mark
// is a hint, never a visibility filter: late commits and edits are resolved
// by ID and xmin on the caller's own snapshot.
func warmRecentOriginNodes(ctx context.Context, after int) int {
	const batch = 384
	latest := after
	var before int
	for n := 0; n < RequestOriginsSampleLimit; n += batch {
		work, cancel := context.WithTimeout(ctx, time.Second)
		tx := LOG_DB.WithContext(work).Model(&Log{}).Where("logs.type IN ?", []int{LogTypeConsume, LogTypeError})
		if after > 0 {
			tx = tx.Where("logs.id > ?", after)
		}
		if before > 0 {
			tx = tx.Where("logs.id < ?", before)
		}
		var entries []originNodeEntry
		err := tx.Select("logs.id, " + originNodeVersion + ", " + logRequestOriginNodeSQL() + " AS node_name").
			Order("logs.id desc").Limit(batch).Find(&entries).Error
		cancel()
		if err != nil || len(entries) == 0 {
			return latest
		}
		latest = max(latest, entries[0].ID)
		rememberOriginNodes(entries)
		before = entries[len(entries)-1].ID
		if len(entries) < batch || before <= 0 {
			return latest
		}
		select {
		case <-ctx.Done():
			return latest
		case <-time.After(100 * time.Millisecond):
		}
	}
	return latest
}

func loadOriginNodes(tx *gorm.DB, rows []RequestOriginRow) error {
	missing := make(map[int]int)
	var ids []int
	originNodes.RLock()
	for i := range rows {
		row := &rows[i]
		if row.Id > 0 && originNodes.db == LOG_DB {
			entry := originNodes.slots[row.Id%len(originNodes.slots)]
			if entry.ID == row.Id && entry.RowVersion == row.RowVersion {
				row.NodeName = entry.NodeName
				continue
			}
		}
		missing[row.Id] = i
		ids = append(ids, row.Id)
	}
	originNodes.RUnlock()
	for batch := range slices.Chunk(ids, 512) {
		var entries []originNodeEntry
		err := tx.Session(&gorm.Session{}).Select("logs.id, "+originNodeVersion+", "+logRequestOriginNodeSQL()+" AS node_name").
			Where("logs.id IN ?", batch).Find(&entries).Error
		if err != nil {
			return err
		}
		for _, entry := range entries {
			rows[missing[entry.ID]].NodeName = entry.NodeName
		}
		rememberOriginNodes(entries)
	}
	return nil
}

func GetRequestOriginRows(ctx context.Context, filter LogFilter, userID int, refs []LiveLogRef, includeIngress bool) ([]RequestOriginRow, bool, error) {
	filter.Category = "model"
	filter.Source = LogSourceUsage
	tx := LOG_DB.WithContext(ctx).Model(&Log{})
	var err error
	if userID > 0 {
		filter.Username = ""
		filter.Usernames = nil
		tx, err = filter.forUser(tx, userID)
	} else {
		tx, err = filter.apply(tx)
	}
	if err != nil {
		return nil, false, err
	}
	columns := "logs.id, logs.user_id, logs.ip, logs.created_at, logs.request_id"
	order := "logs.created_at desc, logs.id desc"
	if includeIngress && refs == nil && common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		// Reapply the entire filter to the live rows. The second read sees
		// exactly the same row versions, including across concurrent edits.
		var rows []RequestOriginRow
		err := tx.Transaction(func(read *gorm.DB) error {
			err := read.Session(&gorm.Session{}).Select(columns + ", " + logIngressHostSQL() + " AS ingress_host, " + originNodeVersion).
				Order(order).Limit(RequestOriginsSampleLimit + 1).Find(&rows).Error
			if err != nil {
				return err
			}
			return loadOriginNodes(read, rows[:min(len(rows), RequestOriginsSampleLimit)])
		}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
		if err != nil {
			return nil, false, err
		}
		return rows[:min(len(rows), RequestOriginsSampleLimit)], len(rows) > RequestOriginsSampleLimit, nil
	}
	if includeIngress {
		columns += ", " + logIngressHostSQL() + " AS ingress_host, " + logRequestOriginNodeSQL() + " AS node_name"
	}
	tx = tx.Select(columns)
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		order = clickHouseLogOrder("logs.")
	}
	rows := make([]RequestOriginRow, 0)
	if refs == nil {
		if err := tx.Order(order).Limit(RequestOriginsSampleLimit + 1).Find(&rows).Error; err != nil {
			return nil, false, err
		}
		truncated := len(rows) > RequestOriginsSampleLimit
		return rows[:min(len(rows), RequestOriginsSampleLimit)], truncated, nil
	}
	// Journal batches are bounded. Split binds for SQLite and keep ClickHouse
	// reads on its time/request sorting key without selecting log bodies.
	seen := make(map[LiveLogRef]bool, len(refs))
	for batch := range slices.Chunk(refs, 300) {
		ids := make([]int, 0, len(batch))
		times := make([]int64, 0, len(batch))
		requests := make([]string, 0, len(batch))
		for _, ref := range batch {
			if seen[ref] {
				continue
			}
			seen[ref] = true
			ids = append(ids, ref.ID)
			times = append(times, ref.CreatedAt)
			requests = append(requests, ref.RequestID)
		}
		if len(ids) == 0 {
			continue
		}
		query := tx.Session(&gorm.Session{}).Where("logs.id IN ?", ids)
		if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
			query = query.Where("logs.created_at IN ? AND logs.request_id IN ?", times, requests)
		}
		var part []RequestOriginRow
		if err := query.Order(order).Find(&part).Error; err != nil {
			return nil, false, err
		}
		rows = append(rows, part...)
	}
	return rows, false, nil
}

func logIngressHostSQL() string {
	return "CASE WHEN logs.ingress_host IS NOT NULL THEN logs.ingress_host ELSE " + legacyLogIngressHostSQL() + " END"
}

func logRequestOriginNodeSQL() string {
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		// The existing safe Host extractor guards casts without reading log bodies
		// into memory; a row without a recorded ingress cannot identify a map route.
		const root = "new_api_log_text_v1((logs.other::json -> 'root_info')::text, 'node_name')"
		const admin = "new_api_log_text_v1((logs.other::json -> 'admin_info')::text, 'node_name')"
		return "CASE WHEN new_api_log_ingress_host_v1(logs.other) IS NOT NULL THEN COALESCE(NULLIF(" + root + ", ''), " + admin + ", '') ELSE '' END"
	}
	root := logTransportFact("string", "root_info", "node_name")
	admin := logTransportFact("string", "admin_info", "node_name")
	if common.UsingLogDatabase(common.DatabaseTypeSQLite) {
		const doc = "(CASE WHEN json_valid(logs.other) THEN logs.other ELSE '{}' END)"
		root = "CASE WHEN json_type(" + doc + ", '$.root_info.node_name') = 'text' THEN json_extract(" + doc + ", '$.root_info.node_name') ELSE '' END"
		admin = "CASE WHEN json_type(" + doc + ", '$.admin_info.node_name') = 'text' THEN json_extract(" + doc + ", '$.admin_info.node_name') ELSE '' END"
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		const doc = "ifNull(logs.other, '')"
		root = "if(JSONType(" + doc + ", 'root_info', 'node_name') = 'String', " + root + ", '')"
		admin = "if(JSONType(" + doc + ", 'admin_info', 'node_name') = 'String', " + admin + ", '')"
	}
	return "COALESCE(NULLIF(TRIM(" + root + "), ''), TRIM(" + admin + "), '')"
}

func legacyLogIngressHostSQL() string {
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return "new_api_log_ingress_host_v1(logs.other)"
	}
	root := logTransportFact("string", "root_info", "ingress_host")
	admin := logTransportFact("string", "admin_info", "ingress_host")
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		const doc = "ifNull(logs.other, '')"
		root = "if(JSONType(" + doc + ", 'root_info', 'ingress_host') = 'String', " + root + ", '')"
		admin = "if(JSONType(" + doc + ", 'admin_info', 'ingress_host') = 'String', " + admin + ", '')"
	}
	if common.UsingLogDatabase(common.DatabaseTypeSQLite) {
		const doc = "(CASE WHEN json_valid(logs.other) THEN logs.other ELSE '{}' END)"
		root = "CASE WHEN json_type(" + doc + ", '$.root_info.ingress_host') = 'text' THEN json_extract(" + doc + ", '$.root_info.ingress_host') ELSE '' END"
		admin = "CASE WHEN json_type(" + doc + ", '$.admin_info.ingress_host') = 'text' THEN json_extract(" + doc + ", '$.admin_info.ingress_host') ELSE '' END"
	}
	return "COALESCE(NULLIF(" + root + ", ''), " + admin + ")"
}
