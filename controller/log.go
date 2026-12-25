package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/gin-gonic/gin"
)

// logFilterFromQuery reads the log search shared by the log list and the log
// export. Channel, username, and client classification are administrator filters.
func logFilterFromQuery(c *gin.Context, admin bool) model.LogFilter {
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	filter := model.LogFilter{
		Source:             model.LogSourceUsage,
		Category:           c.Query("category"),
		Result:             c.Query("result"),
		AdminSelfView:      c.GetInt("role") >= common.RoleAdminUser,
		Type:               logType,
		StartTimestamp:     startTimestamp,
		EndTimestamp:       endTimestamp,
		ModelNames:         logQueryValues(c, "model_name"),
		ReasoningEfforts:   logQueryValues(c, "reasoning_effort"),
		ResponseTransports: logQueryValues(c, "response_transport"),
		IPs:                logQueryValues(c, "ip"),
		TokenNames:         logQueryValues(c, "token_name"),
		Groups:             logQueryValues(c, "group"),
		RequestId:          c.Query("request_id"),
	}
	if admin {
		filter.ClientTools = logQueryValues(c, "client_tool")
		for _, path := range logQueryValues(c, "request_path") {
			path, _, _ = strings.Cut(path, "?")
			filter.RequestPaths = append(filter.RequestPaths, path)
		}
		filter.UpstreamRequestId = c.Query("upstream_request_id")
		filter.Source = model.LogSource(c.DefaultQuery("source", string(model.LogSourceUsage)))
		filter.Usernames = logQueryValues(c, "username")
		channels := logQueryValues(c, "channel")
		for _, raw := range channels {
			id, err := strconv.Atoi(raw)
			if err != nil {
				id = -1
			}
			// Older clients use a lone zero to clear this filter. Zero alongside
			// actual selections is invalid, not an unrestricted alternative.
			if len(channels) == 1 && id == 0 {
				continue
			}
			filter.Channels = append(filter.Channels, id)
		}
	}
	return filter
}

// Repeated query keys are the wire format. Bracketed keys remain compatible
// with clients whose URL encoder uses array notation.
func logQueryValues(c *gin.Context, key string) []string {
	values := append(c.QueryArray(key), c.QueryArray(key+"[]")...)
	result := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" && !seen[value] {
			result = append(result, value)
			seen[value] = true
		}
	}
	return result
}

// limitLogTimeRange returns the start of a log or dashboard search kept within
// the longest log time range. A missing start reaches back the whole range, and
// time after now does not count toward it.
func limitLogTimeRange(startTimestamp int64, endTimestamp int64) (int64, error) {
	maxRange := operation_setting.GetLogSetting().MaxRangeSeconds()
	end := common.GetTimestamp()
	if endTimestamp != 0 {
		end = min(end, endTimestamp)
	}
	if startTimestamp == 0 {
		return end - maxRange, nil
	}
	if end-startTimestamp > maxRange {
		return 0, common.NewMessage("The time range cannot exceed {{days}} days", map[string]any{"days": maxRange / (24 * 60 * 60)})
	}
	return startTimestamp, nil
}

func GetAllLogs(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	filter := logFilterFromQuery(c, true)
	if err := filter.Validate(); err != nil {
		common.ApiError(c, err)
		return
	}
	if filter.Source != model.LogSourceUsage && filter.Source != model.LogSourceTest {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid log source"})
		return
	}
	liveCursor := ""
	if c.Query("live") == "1" && filter.Source == model.LogSourceUsage {
		filter.Live = true
		liveCursor = model.LiveLogCursor()
	}
	logs, total, err := model.GetAllLogsContext(c.Request.Context(), filter, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	model.FormatLogList(logs, c.GetInt("role"), c.Query("compact") == "1")
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, liveLogPage{pageInfo, liveCursor})
}

func GetAllLogRetryAttempts(c *gin.Context)  { getLogRetryAttempts(c, false) }
func GetSelfLogRetryAttempts(c *gin.Context) { getLogRetryAttempts(c, true) }

func getLogRetryAttempts(c *gin.Context, own bool) {
	start, startErr := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	end, endErr := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	requestID := c.Query("request_id")
	if startErr != nil || endErr != nil || len(requestID) > 64 {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return
	}
	owner := 0
	if own {
		owner = c.GetInt("id")
		if owner <= 0 {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		if c.GetInt("role") < common.RoleAdminUser {
			limited, err := limitLogTimeRange(start, end)
			if err != nil {
				common.ApiError(c, err)
				return
			}
			start = limited
		}
	}
	rows, err := model.GetLogRetryAttempts(c.Request.Context(), requestID, start, end, owner, c.GetInt("role"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, rows)
}

func GetLogRequestBody(c *gin.Context) {
	createdAt, err := strconv.ParseInt(c.Query("created_at"), 10, 64)
	ref := c.Query("ref")
	if err != nil || createdAt <= 0 || len(ref) != sha256.Size*2 {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return
	}
	if _, err := hex.DecodeString(ref); err != nil {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return
	}
	body, err := model.GetLogRequestBody(c.Request.Context(), createdAt, c.Query("request_id"), ref)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if body == "" {
		common.ApiErrorStatus(c, http.StatusNotFound, common.NewMessage("No matching results"))
		return
	}
	common.ApiSuccess(c, body)
}

func GetUserLogs(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	filter := logFilterFromQuery(c, false)
	if err := filter.Validate(); err != nil {
		common.ApiError(c, err)
		return
	}
	if c.GetInt("role") < common.RoleAdminUser {
		startTimestamp, err := limitLogTimeRange(filter.StartTimestamp, filter.EndTimestamp)
		if err != nil {
			common.ApiError(c, err)
			return
		}
		filter.StartTimestamp = startTimestamp
	}
	liveCursor := ""
	if c.Query("live") == "1" {
		filter.Live = true
		liveCursor = model.LiveLogCursor()
	}
	logs, total, err := model.GetUserLogsContext(c.Request.Context(), c.GetInt("id"), filter, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, liveLogPage{pageInfo, liveCursor})
}

// ExportAllLogs streams every user's logs matching the search.
func ExportAllLogs(c *gin.Context) {
	exportLogs(c, true)
}

// ExportUserLogs streams the caller's own logs matching the search.
func ExportUserLogs(c *gin.Context) {
	if c.GetInt("role") < common.RoleAdminUser && !operation_setting.GetLogSetting().UserExportEnabled {
		common.ApiErrorT(c, "Log export is disabled")
		return
	}
	exportLogs(c, false)
}

// exportLogs writes one JSON log per line, newest first, and ends with an API
// response object: success with the log count, or the failure. Each user runs
// one export at a time, and every export stays within the longest log time
// range.
func exportLogs(c *gin.Context, all bool) {
	filter := logFilterFromQuery(c, all)
	if err := filter.Validate(); err != nil {
		common.ApiError(c, err)
		return
	}
	if filter.Source != model.LogSourceUsage && filter.Source != model.LogSourceTest {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid log source"})
		return
	}
	startTimestamp, err := limitLogTimeRange(filter.StartTimestamp, filter.EndTimestamp)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	filter.StartTimestamp = startTimestamp

	userId := c.GetInt("id")
	release, ok, err := service.AcquireLogExportLock(userId)
	if err != nil {
		common.SysError(common.LogText("failed to lock log export: %s", err.Error()))
		common.ApiErrorT(c, "Failed to export logs")
		return
	}
	if !ok {
		common.ApiErrorT(c, "Another log export is running. Try again after it finishes.")
		return
	}
	defer release()

	c.Header("Content-Type", "application/x-ndjson; charset=utf-8")
	c.Header("Cache-Control", "no-store")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)

	count := 0
	writeLog := func(log *model.Log) error {
		line, err := common.Marshal(log)
		if err != nil {
			return err
		}
		if _, err := c.Writer.Write(append(line, '\n')); err != nil {
			return err
		}
		count++
		return nil
	}
	ctx := c.Request.Context()
	if all {
		err = model.StreamAllLogs(ctx, filter, c.GetInt("role"), writeLog)
	} else {
		err = model.StreamUserLogs(ctx, userId, filter, writeLog)
	}
	if ctx.Err() != nil {
		return
	}
	// The status is already sent, so the result object becomes the last line.
	if err != nil {
		common.SysError(common.LogText("failed to export logs: %s", err.Error()))
		common.ApiErrorT(c, "Failed to export logs")
		return
	}
	common.ApiSuccess(c, gin.H{"count": count})
}

// Deprecated: SearchAllLogs 已废弃，前端未使用该接口。
func SearchAllLogs(c *gin.Context) {
	common.ApiErrorT(c, "This API is deprecated")
}

// Deprecated: SearchUserLogs 已废弃，前端未使用该接口。
func SearchUserLogs(c *gin.Context) {
	common.ApiErrorT(c, "This API is deprecated")
}

func GetLogByKey(c *gin.Context) {
	tokenId := c.GetInt("token_id")
	if tokenId == 0 {
		common.ApiErrorI18n(c, i18n.MsgTokenInvalid)
		return
	}
	logs, err := model.GetLogByTokenId(tokenId)
	if err != nil {
		c.JSON(200, gin.H{
			"success": false,
			"message": err.Error(),
		})
		return
	}
	c.JSON(200, gin.H{
		"success": true,
		"message": "",
		"data":    logs,
	})
}

func GetLogsStat(c *gin.Context) {
	filter := logFilterFromQuery(c, true)
	if err := filter.Validate(); err != nil {
		common.ApiError(c, err)
		return
	}
	if filter.Source != model.LogSourceUsage && filter.Source != model.LogSourceTest {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid log source"})
		return
	}
	filter.Live = c.Query("live_total") == "1" && filter.Source == model.LogSourceUsage
	stat, err := model.SumUsedQuota(c.Request.Context(), filter, nil, c.GetInt("role") >= common.RoleAdminUser)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, stat)
}

func GetLogsSelfStat(c *gin.Context) {
	filter := logFilterFromQuery(c, false)
	if err := filter.Validate(); err != nil {
		common.ApiError(c, err)
		return
	}
	if c.GetInt("role") < common.RoleAdminUser {
		start, err := limitLogTimeRange(filter.StartTimestamp, filter.EndTimestamp)
		if err != nil {
			common.ApiError(c, err)
			return
		}
		filter.StartTimestamp = start
	}
	userID := c.GetInt("id")
	filter.Live = c.Query("live_total") == "1" && filter.Source == model.LogSourceUsage
	stat, err := model.SumUsedQuota(c.Request.Context(), filter, &userID, false)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, stat)
}
