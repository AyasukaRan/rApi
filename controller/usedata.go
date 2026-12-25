package controller

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"

	"github.com/gin-gonic/gin"
)

func dashboardReportError(c *gin.Context, err error) {
	if errors.Is(err, model.ErrDashboardConsumedPending) {
		c.Header("Retry-After", "2")
		common.ApiErrorStatus(c, http.StatusOK, model.ErrDashboardConsumedPending, gin.H{"code": "BILLING_REPORT_PENDING"})
		return
	}
	common.ApiError(c, err)
}

func parseFlowQuotaTimeRange(c *gin.Context) (int64, int64, bool) {
	startTimestamp, err := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	if err != nil || startTimestamp <= 0 {
		common.ApiErrorMsg(c, "invalid start_timestamp")
		return 0, 0, false
	}
	endTimestamp, err := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	if err != nil || endTimestamp <= 0 {
		common.ApiErrorMsg(c, "invalid end_timestamp")
		return 0, 0, false
	}
	if endTimestamp < startTimestamp {
		common.ApiErrorMsg(c, "invalid time range")
		return 0, 0, false
	}
	return startTimestamp, endTimestamp, true
}

func GetAllQuotaDates(c *gin.Context) {
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	username := c.Query("username")
	ctx := model.WithDashboardReportSnapshot(c.Request.Context(), startTimestamp, endTimestamp, username)
	dates, err := model.GetAllQuotaDatesContext(ctx, startTimestamp, endTimestamp, username)
	if err == nil && c.GetInt("role") >= common.RoleAdminUser {
		err = model.AttachQuotaFinance(ctx, dates, startTimestamp, endTimestamp, username, false)
	}
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    dates,
	})
	return
}

func GetQuotaDatesByUser(c *gin.Context) {
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	ctx := model.WithDashboardReportSnapshot(c.Request.Context(), startTimestamp, endTimestamp, "")
	dates, err := model.GetQuotaDataGroupByUserContext(ctx, startTimestamp, endTimestamp)
	if err == nil && c.GetInt("role") >= common.RoleAdminUser {
		err = model.AttachQuotaFinance(ctx, dates, startTimestamp, endTimestamp, "", true)
	}
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    dates,
	})
}

func GetUserQuotaDates(c *gin.Context) {
	userId := c.GetInt("id")
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	startTimestamp, err := limitLogTimeRange(startTimestamp, endTimestamp)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	dates, err := model.GetQuotaDataByUserIdContext(c.Request.Context(), userId, startTimestamp, endTimestamp)
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    dates,
	})
	return
}

func GetAllFlowQuotaDates(c *gin.Context) {
	startTimestamp, endTimestamp, ok := parseFlowQuotaTimeRange(c)
	if !ok {
		return
	}
	username := c.Query("username")
	if c.Query("include_channel_keys") == "1" {
		role := c.GetInt("role")
		if role < common.RoleAdminUser || !authz.Can(c.GetInt("id"), role, authz.ChannelRead) {
			common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
			return
		}
		filters := model.DashboardFilters{Users: logQueryValues(c, "users"), Models: logQueryValues(c, "models"), Groups: logQueryValues(c, "groups"), Nodes: logQueryValues(c, "nodes")}
		if len(filters.Users) == 0 && username != "" {
			filters.Users = []string{username}
		}
		if role < common.RoleRootUser && len(filters.Nodes) > 0 {
			common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
			return
		}
		for _, value := range logQueryValues(c, "channels") {
			id, err := strconv.Atoi(value)
			if err != nil {
				common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
				return
			}
			filters.Channels = append(filters.Channels, id)
		}
		if endTimestamp > time.Now().Add(time.Minute).Unix() {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
			return
		}
		query := model.DashboardQuery{From: startTimestamp * 1000, To: (endTimestamp + 1) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "flow", Metric: "requests", Filters: filters}}}
		if err := model.ValidateDashboardQuery(&query); err != nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		flow, err := service.QueryChannelKeyFlow(ctx, query, role)
		if err != nil {
			common.ApiErrorStatus(c, http.StatusServiceUnavailable, common.NewMessage("Failed to load"))
			return
		}
		c.JSON(http.StatusOK, gin.H{"success": true, "message": "", "data": flow.Data, "coverage": flow.Coverage})
		return
	}
	ctx := model.WithDashboardReportSnapshot(c.Request.Context(), startTimestamp, endTimestamp, username)
	dates, err := model.GetFlowQuotaDataContext(ctx, startTimestamp, endTimestamp, username, 0, c.GetInt("role"))
	if err == nil && c.GetInt("role") >= common.RoleAdminUser {
		err = model.AttachFlowFinance(ctx, dates, startTimestamp, endTimestamp, username, c.GetInt("role"))
	}
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    dates,
	})
	return
}

func GetUserFlowQuotaDates(c *gin.Context) {
	if c.Query("include_channel_keys") == "1" {
		common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
		return
	}
	userId := c.GetInt("id")
	startTimestamp, endTimestamp, ok := parseFlowQuotaTimeRange(c)
	if !ok {
		return
	}
	if _, err := limitLogTimeRange(startTimestamp, endTimestamp); err != nil {
		common.ApiError(c, err)
		return
	}
	dates, err := model.GetFlowQuotaDataContext(c.Request.Context(), startTimestamp, endTimestamp, "", userId, common.RoleCommonUser)
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    dates,
	})
	return
}

func GetAllSourceQuotaDates(c *gin.Context) {
	startTimestamp, endTimestamp, ok := parseFlowQuotaTimeRange(c)
	if !ok {
		return
	}
	timeSeries, ok := parseSourceQuotaTimeSeries(c)
	if !ok {
		return
	}
	username := c.Query("username")
	ctx := model.WithDashboardReportSnapshot(c.Request.Context(), startTimestamp, endTimestamp, username)
	rows, err := model.GetSourceQuotaDataContext(ctx, startTimestamp, endTimestamp, username, c.GetInt("id"), c.GetInt("role"), timeSeries)
	if err == nil && c.GetInt("role") >= common.RoleAdminUser {
		err = model.AttachSourceFinance(ctx, rows, startTimestamp, endTimestamp, username, timeSeries)
	}
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	common.ApiSuccess(c, rows)
}

func GetUserSourceQuotaDates(c *gin.Context) {
	startTimestamp, endTimestamp, ok := parseFlowQuotaTimeRange(c)
	if !ok {
		return
	}
	if endTimestamp-startTimestamp > 2592000 {
		common.ApiErrorMsg(c, "时间跨度不能超过 1 个月")
		return
	}
	timeSeries, ok := parseSourceQuotaTimeSeries(c)
	if !ok {
		return
	}
	rows, err := model.GetSourceQuotaDataContext(c.Request.Context(), startTimestamp, endTimestamp, "", c.GetInt("id"), common.RoleCommonUser, timeSeries)
	if err != nil {
		dashboardReportError(c, err)
		return
	}
	common.ApiSuccess(c, rows)
}

func parseSourceQuotaTimeSeries(c *gin.Context) (bool, bool) {
	if _, exists := c.Request.URL.Query()["time_series"]; !exists {
		return false, true
	}
	timeSeries, err := strconv.ParseBool(c.Query("time_series"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid time_series"})
		return false, false
	}
	return timeSeries, true
}
