package router

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/controller"
	"github.com/QuantumNous/new-api/middleware"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"

	"github.com/gin-gonic/gin"
)

func SetRouter(router *gin.Engine, assets WebAssets) {
	if common.AppComponent == common.ComponentMigrate {
		return
	}
	router.GET("/internal/health", func(c *gin.Context) {
		host, _, err := net.SplitHostPort(c.Request.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			c.Status(http.StatusForbidden)
			return
		}
		if runtime.GOOS == "linux" && common.AppComponent != common.ComponentAll {
			c.Header("X-New-Api-Component-Control", "1")
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "component": common.AppComponent})
	})
	router.GET("/internal/metrics", gin.WrapF(perfmetrics.ServePrometheus))
	if common.ComponentEnabled(common.ComponentSync) || common.AppComponent == common.ComponentTrace {
		router.POST("/internal/satellite/sync", middleware.SatelliteSyncRateLimit(), controller.SatelliteSync)
	}
	if common.ComponentEnabled(common.ComponentSync) {
		router.POST("/internal/satellite/daily-quota", middleware.SatelliteDailyQuotaRateLimit(), controller.SatelliteSync)
	}
	if common.AppComponent == common.ComponentGateway {
		SetDashboardTelemetryRouter(router)
	}
	if common.ComponentEnabled(common.ComponentManagement) {
		SetApiRouter(router)
		if !common.IsSatellite() {
			router.Any("/grafana/*path", middleware.GrafanaAuth(), controller.ProxyGrafana)
		}
	}
	if common.ComponentEnabled(common.ComponentGateway) && !common.IsSatellite() {
		SetDashboardRouter(router)
	}
	var pluginDispatcher gin.HandlerFunc
	if common.ComponentEnabled(common.ComponentGateway) {
		SetRelayRouter(router)
		SetTaskPluginProtocolRouter(router)
		SetVideoRouter(router)
		SetTaskRouter(router)
		pluginDispatcher = SetPluginRouter(router)
	}
	webRedirect := common.ComponentEnabled(common.ComponentGateway) && os.Getenv("WEB_ACCEL_REDIRECT") == "true"
	if common.AppComponent != common.ComponentAll {
		if pluginDispatcher != nil {
			router.NoRoute(pluginDispatcher, func(c *gin.Context) {
				if webRedirect {
					serveAcceleratedWeb(c)
					return
				}
				controller.RelayNotFound(c)
			})
		} else {
			router.NoRoute(controller.RelayNotFound)
		}
		return
	}
	frontendBaseUrl := os.Getenv("FRONTEND_BASE_URL")
	if common.IsMasterNode && frontendBaseUrl != "" {
		frontendBaseUrl = ""
		common.SysLog(common.LogText("FRONTEND_BASE_URL is ignored on master node"))
	}
	if frontendBaseUrl == "" || webRedirect {
		SetWebRouter(router, assets, pluginDispatcher)
	} else {
		frontendBaseUrl = strings.TrimSuffix(frontendBaseUrl, "/")
		router.NoRoute(
			pluginDispatcher,
			middleware.RouteTag("web"),
			middleware.AccessTokenAudit(),
			func(c *gin.Context) {
				if common.IsSatellite() && (strings.HasPrefix(c.Request.URL.Path, "/api") || strings.HasPrefix(c.Request.URL.Path, "/v1") || strings.HasPrefix(c.Request.URL.Path, "/internal/")) {
					controller.RelayNotFound(c)
					return
				}
				c.Redirect(http.StatusMovedPermanently, fmt.Sprintf("%s%s", frontendBaseUrl, c.Request.RequestURI))
			},
		)
	}
}
