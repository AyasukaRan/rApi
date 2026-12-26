package main

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/controller"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/oauth"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/pkg/wsmanager"
	"github.com/QuantumNous/new-api/relay"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	kitutil "github.com/QuantumNous/new-api/relaykit/relayconvert/kitutil"
	"github.com/QuantumNous/new-api/router"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	_ "github.com/QuantumNous/new-api/setting/performance_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"
)

//go:embed web/dist
var buildFS embed.FS

//go:embed web/dist/index.html
var indexPage []byte

func main() {
	if len(os.Args) > 1 && os.Args[1] == "plugin" {
		os.Exit(jsplugin.RunCLI(os.Args[2:], os.Stdout, os.Stderr))
	}
	startTime := time.Now()
	kitutil.SetLogging(common.SysLog, func(message string) {
		logger.LogError(nil, message)
	})
	kitutil.SetSystemErrorLogging(common.SysError)

	err := InitResources()
	if err != nil {
		common.FatalLog(common.LogText("failed to initialize resources: %s", err.Error()))
		return
	}

	common.SysLog(common.LogText("New API %s started", common.Version))
	if os.Getenv("GIN_MODE") != "debug" {
		gin.SetMode(gin.ReleaseMode)
	}
	if common.DebugEnabled {
		common.SysLog(common.LogText("running in debug mode"))
	}

	kitutil.Debug.Store(common.DebugEnabled)

	defer func() {
		err := model.CloseDB()
		if err != nil {
			common.FatalLog(common.LogText("failed to close database: %s", err.Error()))
		}
	}()
	if common.AppComponent == common.ComponentMigrate {
		common.SysLog("database initialization completed")
		return
	}
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()
	stopMetrics := perfmetrics.InitContext(workerCtx)
	defer stopMetrics()
	service.StartTraceHandoff(workerCtx)
	if common.ComponentEnabled(common.ComponentGateway) {
		service.StartDeepSeekEdgeOne(workerCtx)
	}
	requestRuntime := common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement || common.AppComponent == common.ComponentJobs

	if common.RedisEnabled {
		// for compatibility with old versions
		common.MemoryCacheEnabled = true
	}
	if common.MemoryCacheEnabled && requestRuntime {
		common.SysLog(common.LogText("memory cache enabled"))
		common.SysLog(common.LogText("sync frequency: %d seconds", common.SyncFrequency))

		// Add panic recovery and retry for InitChannelCache
		func() {
			defer func() {
				if r := recover(); r != nil {
					if common.AppComponent != common.ComponentAll {
						common.FatalLog("channel cache initialization failed; repair the database before starting components")
						return
					}
					common.SysLog(common.LogText("InitChannelCache panic: %v, retrying once", r))
					// Retry once
					_, _, fixErr := model.FixAbility()
					if fixErr != nil {
						common.FatalLog(common.LogText("InitChannelCache failed: %s", fixErr.Error()))
					}
				}
			}()
			model.InitChannelCache()
		}()

		if common.AppComponent == common.ComponentAll {
			go model.SyncChannelCache(common.SyncFrequency)
		}
	}
	if common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement {
		wsmanager.StartSubscriber(workerCtx)
	}
	// Every log producer publishes its own pending references and active lease.
	// Keep this feed alive until task/trace writers have finished during drain.
	liveLogCtx, stopLiveLogs := context.WithCancel(context.Background())
	liveLogDone := model.StartLiveLogFeed(liveLogCtx)
	defer func() { stopLiveLogs(); <-liveLogDone }()
	// Verify the local GeoIP file in the background before the first map view,
	// without delaying relay startup when the optional database is large.
	if common.ComponentEnabled(common.ComponentManagement) || common.AppComponent == common.ComponentGateway {
		go common.DefaultGeoIPResolver().Status()
	}
	var originDone chan struct{}
	if (common.IsMasterNode || common.IsSatellite()) && (common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement) {
		originCtx, stopOrigins := context.WithCancel(workerCtx)
		originDone = make(chan struct{})
		go func() {
			defer close(originDone)
			model.WarmRequestOriginIngressHosts(originCtx)
		}()
		defer func() {
			stopOrigins()
			<-originDone
		}()
	}

	// Warm pricing after channel cache initialization so Advanced Custom
	// endpoint inference can read cached route settings on first request.
	if requestRuntime {
		model.GetPricing()

		// The first plugin sync finishes before the server accepts requests, so no
		// request runs without the uploaded plugins.
		controller.SyncTaskPluginsOnce()
	}

	// Every node reloads a topic within seconds of a write to it on any node.
	// The periodic reloads below stay for writes that do not bump a topic.
	service.RegisterSyncTopic(model.SyncTopicOptions, func(context.Context) error { return model.LoadOptionsFromDatabase() })
	if requestRuntime && (common.MemoryCacheEnabled || common.IsMasterNode) {
		service.RegisterSyncTopic(model.SyncTopicChannels, func(ctx context.Context) error {
			if common.MemoryCacheEnabled {
				model.InitChannelCache()
			}
			if common.ComponentEnabled(common.ComponentJobs) {
				return service.ScanScheduledPlugins(ctx)
			}
			return nil
		})
	}
	if requestRuntime {
		service.RegisterSyncTopic(model.SyncTopicAuthz, func(context.Context) error { return authz.ReloadPolicy() })
		service.RegisterSyncTopic(model.SyncTopicPlugins, controller.SyncTaskPluginsOnceContext)
		service.RegisterSyncTopic(model.SyncTopicOAuthProviders, func(context.Context) error { return oauth.LoadCustomProviders() })
		service.RegisterSyncTopic(model.SyncTopicModels, func(context.Context) error {
			model.RefreshPricing()
			return nil
		})
	}
	if requestRuntime && !common.RedisEnabled {
		// With Redis every node shares the plan cache.
		service.RegisterSyncTopic(model.SyncTopicSubscriptionPlans, func(context.Context) error { return model.PurgeSubscriptionPlanCache() })
	}
	service.StartNodeSyncContext(workerCtx)
	service.InitKeyUsageHistory()
	service.InitDailyQuotaAccounting()
	if !common.SatelliteReceiverOnly && common.ComponentEnabled(common.ComponentGateway) {
		service.StartMinuteBillingLimits(workerCtx)
	}
	if common.ComponentEnabled(common.ComponentSync) {
		service.StartKeyUsageArchive(workerCtx)
		service.StartDailyQuotaAccounting(workerCtx)
	}
	if common.ComponentEnabled(common.ComponentSync) || common.AppComponent == common.ComponentTrace {
		service.StartSatelliteSync(workerCtx)
	}

	// 热更新配置
	if common.AppComponent == common.ComponentAll {
		go model.SyncOptions(common.SyncFrequency)
		go controller.SyncTaskPlugins()
		// Legacy deployments also reload writes made outside the topic protocol.
		go authz.StartPolicySync(common.SyncFrequency)
	}

	// 数据看板
	service.StartChannelKeyDashboard(workerCtx)
	if common.IsMasterNode && !common.IsSatellite() && common.ComponentEnabled(common.ComponentJobs) {
		done := make(chan struct{})
		ctx, stop := context.WithCancel(workerCtx)
		go func() {
			defer close(done)
			model.WarmRectificationActivity(ctx)
		}()
		defer func() { stop(); <-done }()
	}
	// These deltas belong to the process producing requests or importing logs.
	var quotaDataDone chan struct{}
	if !common.SatelliteReceiverOnly && (common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement || common.AppComponent == common.ComponentJobs || common.AppComponent == common.ComponentSync) {
		quotaDataDone = make(chan struct{})
		go func() {
			defer close(quotaDataDone)
			model.UpdateQuotaDataContext(workerCtx)
		}()
	}
	var financeDone chan struct{}
	if common.ComponentEnabled(common.ComponentJobs) && common.IsMasterNode && model.DashboardFinanceRollupEnabled() {
		financeCtx, stopFinance := context.WithCancel(workerCtx)
		financeDone = make(chan struct{})
		go func() {
			defer close(financeDone)
			model.WarmDashboardFinanceHours(financeCtx)
		}()
		defer func() {
			stopFinance()
			<-financeDone
		}()
	}

	// CHANNEL_UPDATE_FREQUENCY schedules the update of all balances, a system
	// task registered below.
	if os.Getenv("CHANNEL_UPDATE_FREQUENCY") != "" {
		if _, err := strconv.Atoi(os.Getenv("CHANNEL_UPDATE_FREQUENCY")); err != nil {
			common.FatalLog(common.LogText("failed to parse CHANNEL_UPDATE_FREQUENCY: %s", err.Error()))
		}
	}

	// Codex credential auto-refresh check every 10 minutes, refresh when expires within 1 day
	if common.ComponentEnabled(common.ComponentJobs) {
		service.StartCodexCredentialAutoRefreshTaskContext(workerCtx)
		service.StartSub2APIBillingSyncContext(workerCtx)

		// Plugin credential refresh before expiry, on the master node every minute
		service.StartPluginCredentialRefreshTaskContext(workerCtx)

		// Subscription quota reset task (daily/weekly/monthly/custom)
		service.StartSubscriptionQuotaResetTaskContext(workerCtx)
		service.StartAuthArtifactCleanupContext(workerCtx)
	}

	// Report this process as a system instance so the System Info page can show
	// all currently alive nodes in multi-instance deployments.
	reporterCtx, stopReporter := context.WithCancel(context.Background())
	reporterDone := service.StartSystemInstanceReporterContext(reporterCtx)
	defer func() { stopReporter(); <-reporterDone }()
	var traceBackfillDone chan struct{}
	if !common.SatelliteReceiverOnly && common.ComponentEnabled(common.ComponentTrace) {
		service.StartRequestTraceCleanupContext(workerCtx)
		if common.IsMasterNode {
			traceBackfillDone = make(chan struct{})
			go func() {
				defer close(traceBackfillDone)
				if err := service.BackfillTraceConversationFilters(workerCtx); err != nil {
					common.SysError("failed to index historical conversation filters: " + err.Error())
				}
			}()
			defer func() { stopWorkers(); <-traceBackfillDone }()
		}
	}

	// Wire task polling adaptor factory (breaks service -> relay import cycle).
	// Must run before the system task runner starts: the async_task_poll handler
	// calls service.RunTaskPollingOnce, which needs this factory set.
	service.GetTaskAdaptorFunc = func(platform constant.TaskPlatform) service.TaskPollingAdaptor {
		a := relay.GetTaskAdaptor(platform)
		if a == nil {
			return nil
		}
		return a
	}
	service.ReportTaskFunc = requestplugin.ReportTask

	// Register the periodic channel test, balance update, upstream model update,
	// and async task polling (Midjourney / Suno / video) jobs as scheduled system tasks
	// (DB-lease dedup across masters + run history), then start the runner that
	// schedules and executes them. Master-only execution and the UpdateTask
	// switch are enforced inside the runner and each handler's Enabled().
	var taskRunnerDone chan struct{}
	if common.ComponentEnabled(common.ComponentJobs) {
		controller.RegisterScheduledSystemTasks()
		taskRunnerDone = make(chan struct{})
		go func() {
			defer close(taskRunnerDone)
			if err := service.RunSystemTaskRunner(workerCtx); err != nil {
				common.SysError("system task runner stopped: " + err.Error())
			}
		}()
	}

	var stopBatchUpdater func(context.Context) error
	if !common.IsSatellite() && (common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement || common.AppComponent == common.ComponentJobs || common.AppComponent == common.ComponentSync) {
		common.BatchUpdateEnabled = os.Getenv("BATCH_UPDATE_ENABLED") == "true"
		if common.BatchUpdateEnabled {
			common.SysLog(common.LogText("batch update enabled with interval %ss", strconv.Itoa(common.BatchUpdateInterval)))
		}
		// Disabling new batch writes must still recover previously persisted work.
		stopBatchUpdater = model.InitBatchUpdater()
	}

	host := os.Getenv("HOST")
	if os.Getenv("ENABLE_PPROF") == "true" {
		common.SysLog("authenticated pprof diagnostics enabled")
	}

	err = common.StartPyroScope()
	if err != nil {
		common.SysError(common.LogText("start pyroscope error : %v", err))
	}

	// Initialize HTTP server
	server := gin.New()
	if err := middleware.ConfigureTrustedProxies(server); err != nil {
		common.FatalLog(common.LogText("failed to configure trusted proxies: %s", err.Error()))
		return
	}
	server.Use(middleware.PanicRecover())
	// This will cause SSE not to work!!!
	//server.Use(gzip.Gzip(gzip.DefaultCompression))
	server.Use(middleware.RequestId())
	server.Use(middleware.Version())
	server.Use(middleware.I18n())
	middleware.SetUpLogger(server)
	InjectUmamiAnalytics()
	InjectGoogleAnalytics()

	// 设置路由
	router.SetRouter(server, router.WebAssets{
		BuildFS:   buildFS,
		IndexPage: indexPage,
	})
	var port = os.Getenv("PORT")
	if port == "" {
		port = strconv.Itoa(*common.Port)
	}

	srv := &http.Server{
		Addr:    net.JoinHostPort(host, port),
		Handler: service.TrackSystemComponentRequests(server),
	}
	srv.RegisterOnShutdown(controller.StopLiveLogStreams)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	// Numeric Linux signals keep Windows builds compatible. Register before
	// opening health so the advertised control capability is safe to invoke.
	dashboardDrainSignal, componentReadySignal := syscall.Signal(12), syscall.Signal(10)
	if runtime.GOOS == "linux" {
		signal.Notify(quit, dashboardDrainSignal)
		if common.AppComponent != common.ComponentAll {
			signal.Notify(quit, componentReadySignal)
		}
	}
	defer signal.Stop(quit)
	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		common.FatalLog(common.LogText("failed to start HTTP server: %s", err.Error()))
		return
	}
	service.SetSystemComponentState(service.SystemComponentReady)

	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			common.FatalLog(common.LogText("failed to start HTTP server: %s", err.Error()))
		}
	}()

	common.LogStartupSuccess(startTime, host, port)

	sig := <-quit
	for runtime.GOOS == "linux" {
		if sig == dashboardDrainSignal {
			if common.AppComponent != common.ComponentAll {
				service.SetSystemComponentState(service.SystemComponentDraining)
			}
			// Retire dashboard subscriptions without closing model admission.
			controller.DrainLiveLogStreams()
		} else if sig == componentReadySignal && common.AppComponent != common.ComponentAll {
			service.SetSystemComponentState(service.SystemComponentReady)
		} else {
			break
		}
		sig = <-quit
	}
	common.SysLog(common.LogText("received signal: %v, shutting down...", sig))
	service.SetSystemComponentState(service.SystemComponentDraining)

	// The all-in-one shutdown keeps its existing deadline. Split components
	// must finish accepted work before their private volumes or DBs are closed.
	shutdownTimeout := time.Duration(common.GetEnvOrDefault("SHUTDOWN_TIMEOUT_SECONDS", 120)) * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		if common.AppComponent == common.ComponentAll {
			common.SysError(common.LogText("server forced to shutdown: %v", err))
		} else {
			common.SysLog("component is waiting for active HTTP requests before exit")
			for {
				if err := srv.Shutdown(context.Background()); err == nil {
					break
				}
				time.Sleep(time.Second)
			}
		}
	}
	waitCtx := ctx
	if common.AppComponent != common.ComponentAll {
		waitCtx = context.Background()
	}
	// A shutdown deadline cannot discard a handler that can still enqueue money.
	if err := service.WaitSystemComponentRequests(context.Background()); err != nil {
		common.SysError("active HTTP handlers did not finish before shutdown: " + err.Error())
	}
	stopWorkers()
	for _, done := range []<-chan struct{}{originDone, financeDone, traceBackfillDone} {
		if done == nil {
			continue
		}
		select {
		case <-done:
		case <-waitCtx.Done():
			common.SysError("component initialization workers did not finish before shutdown")
		}
	}
	if quotaDataDone != nil {
		select {
		case <-quotaDataDone:
		case <-waitCtx.Done():
			common.SysError("dashboard data updates did not finish before shutdown")
		}
	}
	if taskRunnerDone != nil {
		<-taskRunnerDone
	}
	if err := service.WaitComponentWorkers(context.Background()); err != nil {
		common.SysError("component workers did not finish before shutdown: " + err.Error())
	}
	if err := service.WaitBillingRefunds(context.Background()); err != nil {
		common.SysError("billing refunds did not finish before shutdown: " + err.Error())
	}
	if stopBatchUpdater != nil {
		for {
			err := stopBatchUpdater(context.Background())
			if err == nil {
				break
			}
			common.SysError("pending quota updates did not finish before shutdown: " + err.Error())
			// Keep the process draining and observable until its money is durable.
			retry := time.NewTimer(time.Second)
			<-retry.C
		}
	}
	stopMetrics()
	if err := perfmetrics.Flush(); err != nil {
		common.SysError("failed to persist performance metrics during shutdown: " + err.Error())
	}
	// 内存中的看板数据保存入库，避免重启丢失未落库数据 (issue #5679)
	if common.DataExportEnabled {
		model.SaveQuotaDataCache()
	}
	if err := service.DrainRequestTraces(waitCtx); err != nil {
		common.SysError("request trace writes did not finish before shutdown: " + err.Error())
	}
	stopLiveLogs()
	<-liveLogDone
	stopReporter()
	<-reporterDone
	if common.AppComponent != common.ComponentAll {
		service.SetSystemComponentState(service.SystemComponentStopped)
		if err := service.ReportCurrentSystemInstance(); err != nil {
			common.SysError("final component state could not be persisted: " + err.Error())
		}
	}
	common.SysLog(common.LogText("server exited"))
}

func InjectUmamiAnalytics() {
	analyticsInjectBuilder := &strings.Builder{}
	if os.Getenv("UMAMI_WEBSITE_ID") != "" {
		umamiSiteID := os.Getenv("UMAMI_WEBSITE_ID")
		umamiScriptURL := os.Getenv("UMAMI_SCRIPT_URL")
		if umamiScriptURL == "" {
			umamiScriptURL = "https://analytics.umami.is/script.js"
		}
		analyticsInjectBuilder.WriteString("<script defer src=\"")
		analyticsInjectBuilder.WriteString(umamiScriptURL)
		analyticsInjectBuilder.WriteString("\" data-website-id=\"")
		analyticsInjectBuilder.WriteString(umamiSiteID)
		analyticsInjectBuilder.WriteString("\"></script>")
	}
	analyticsInjectBuilder.WriteString("<!--Umami QuantumNous-->\n")
	analyticsInject := []byte(analyticsInjectBuilder.String())
	placeholder := []byte("<!--umami-->\n")
	indexPage = bytes.ReplaceAll(indexPage, placeholder, analyticsInject)
}

func InjectGoogleAnalytics() {
	analyticsInjectBuilder := &strings.Builder{}
	if os.Getenv("GOOGLE_ANALYTICS_ID") != "" {
		gaID := os.Getenv("GOOGLE_ANALYTICS_ID")
		// Google Analytics 4 (gtag.js)
		analyticsInjectBuilder.WriteString("<script async src=\"https://www.googletagmanager.com/gtag/js?id=")
		analyticsInjectBuilder.WriteString(gaID)
		analyticsInjectBuilder.WriteString("\"></script>")
		analyticsInjectBuilder.WriteString("<script>")
		analyticsInjectBuilder.WriteString("window.dataLayer = window.dataLayer || [];")
		analyticsInjectBuilder.WriteString("function gtag(){dataLayer.push(arguments);}")
		analyticsInjectBuilder.WriteString("gtag('js', new Date());")
		analyticsInjectBuilder.WriteString("gtag('config', '")
		analyticsInjectBuilder.WriteString(gaID)
		analyticsInjectBuilder.WriteString("');")
		analyticsInjectBuilder.WriteString("</script>")
	}
	analyticsInjectBuilder.WriteString("<!--Google Analytics QuantumNous-->\n")
	analyticsInject := []byte(analyticsInjectBuilder.String())
	placeholder := []byte("<!--Google Analytics-->\n")
	indexPage = bytes.ReplaceAll(indexPage, placeholder, analyticsInject)
}

func InitResources() error {
	// Initialize resources here if needed
	// This is a placeholder function for future resource initialization
	err := godotenv.Load(".env")
	if err != nil {
		if common.DebugEnabled {
			common.SysLog(common.LogText("No .env file found, using default environment variables. If needed, please create a .env file and set the relevant variables."))
		}
	}

	// 加载环境变量
	common.InitEnv()
	if err := common.InitAppComponent(); err != nil {
		return err
	}
	if err := service.ValidateComponentWorkers(); err != nil {
		return err
	}
	if !common.ComponentEnabled(common.ComponentMigrate) && os.Getenv("BATCH_UPDATE_ENABLED") == "true" {
		return fmt.Errorf("split components require BATCH_UPDATE_ENABLED=false for transactional task settlement")
	}

	quotaSQLAuthority := os.Getenv("REQUEST_QUOTA_SQL_AUTHORITY")
	if quotaSQLAuthority != "" && quotaSQLAuthority != "true" && quotaSQLAuthority != "false" {
		return errors.New("REQUEST_QUOTA_SQL_AUTHORITY must be true or false")
	}
	if (model.RequestSettlementEnabled() || quotaSQLAuthority == "true") && (os.Getenv("BATCH_UPDATE_ENABLED") != "false" || os.Getenv("REQUEST_SETTLEMENT_LEGACY_DRAINED") != "true") {
		return errors.New("request settlement and SQL quota authority require disabled batch writes and a verified legacy-writer drain")
	}

	logger.SetupLogger()

	// Initialize model settings
	ratio_setting.InitRatioSettings()

	service.InitHttpClient()

	// Initialize SQL Database
	err = model.InitDB()
	if err != nil {
		common.FatalLog(common.LogText("failed to initialize database: %s", err.Error()))
		return err
	}
	// Configuration reconciliation invalidates quota and credential caches.
	// Initialize Redis before the first satellite snapshot is applied.
	if common.AppComponent != common.ComponentMigrate {
		err = common.InitRedisClient()
		if err != nil {
			return err
		}
	}
	if common.IsSatellite() && common.AppComponent != common.ComponentMigrate {
		if common.ComponentEnabled(common.ComponentSync) && (os.Getenv("SYNC_LANE") == "" || os.Getenv("SYNC_LANE") == service.SatelliteSyncModeConfig) {
			if err := service.ValidateSatelliteSyncConfiguration(); err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
			err := service.SyncSatelliteOnce(ctx, false)
			cancel()
			if err != nil {
				if !model.SatelliteHasConfiguration(context.Background()) {
					return fmt.Errorf("initial satellite synchronization failed: %w", err)
				}
				common.SysError("satellite starting with its last committed configuration; synchronization will retry")
			}
		} else if !model.SatelliteHasConfiguration(context.Background()) {
			return fmt.Errorf("satellite configuration must be committed by the config component before starting other components")
		}
	}
	// Before the loads below: a write made while they run is reloaded later.
	if common.AppComponent != common.ComponentMigrate {
		service.ReadStartupSyncRevisions()
	}
	if common.AppComponent != common.ComponentSync && common.AppComponent != common.ComponentTrace {
		if err = authz.Init(model.DB); err != nil {
			common.FatalLog(common.LogText("failed to initialize authorization: %s", err.Error()))
			return err
		}
	}
	if common.IsMasterNode && common.ComponentEnabled(common.ComponentMigrate) {
		// The master rewrote the built-in role policies.
		model.BumpSyncTopic(model.SyncTopicAuthz)
	}
	// Channel credentials use the same browser envelope even when password-login
	// encryption is disabled. Replicas must load the shared key in either case.
	if !common.IsSatellite() && common.AppComponent != common.ComponentSync && common.AppComponent != common.ComponentTrace {
		if err = model.InitPasswordEncryption(); err != nil {
			common.FatalLog(common.LogText("failed to initialize password encryption: %s", err.Error()))
			return err
		}
	}

	model.CheckSetup()

	// Initialize options, should after model.InitDB()
	if common.IsMasterNode && common.ComponentEnabled(common.ComponentMigrate) {
		if err := model.MigrateRetiredFrontendOptions(); err != nil {
			common.SysError(common.LogText("failed to migrate retired frontend options: %s", err.Error()))
		}
		if err := model.MigrateSensitiveWords(); err != nil {
			common.SysError(common.LogText("failed to migrate sensitive words: %s", err.Error()))
		}
	}
	model.InitOptionMap()

	// 清理旧的磁盘缓存文件
	if common.AppComponent != common.ComponentMigrate {
		common.CleanupOldCacheFiles()
	}

	// Initialize SQL Database
	err = model.InitLogDB()
	if err != nil {
		return err
	}
	if !common.IsSatellite() && (common.ComponentEnabled(common.ComponentManagement) || common.ComponentEnabled(common.ComponentJobs) || common.AppComponent == common.ComponentMigrate) {
		migrate := common.ComponentEnabled(common.ComponentMigrate) && (common.IsMasterNode || common.AppComponent == common.ComponentMigrate)
		if migrate {
			if err := model.DB.AutoMigrate(&model.RectificationSnapshot{}); err != nil {
				common.SysError(common.LogText("Failed to initialize rectification statistics: %s", err.Error()))
			}
		}
		if err := model.InitChannelKeyDashboardSnapshots(migrate); err != nil {
			// A failed cache migration must not prevent normal request admission.
			common.SysError(common.LogText("Channel Key snapshot storage unavailable, using in-memory statistics"))
		}
	}
	if common.AppComponent == common.ComponentMigrate || (common.AppComponent == common.ComponentAll && (common.IsMasterNode || common.IsSatellite())) {
		if err := model.InitTaskSettlementStore(); err != nil {
			return err
		}
	}
	if common.ComponentEnabled(common.ComponentGateway) || common.ComponentEnabled(common.ComponentJobs) || common.AppComponent == common.ComponentMigrate {
		if model.RequestSettlementEnabled() && common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
			return errors.New("request settlement requires a transactional log database")
		}
		if model.RequestSettlementEnabled() || quotaSQLAuthority == "true" {
			if model.DB.Migrator().HasTable(&model.QuotaBatch{}) {
				var pending []model.QuotaBatch
				if err := model.DB.Select("id").Where("applied = ?", false).Limit(1).Find(&pending).Error; err != nil {
					return err
				}
				if len(pending) != 0 {
					return errors.New("legacy quota batches must be recovered before enabling request settlement or SQL quota authority")
				}
			}
		}
		if err := model.InitRequestSettlementJournal(); err != nil {
			if model.RequestSettlementEnabled() {
				return err
			}
			common.SysError(common.LogText("Financial intent recovery directory is unavailable; new durable admission is disabled"))
		}
		if model.RequestSettlementEnabled() || model.DB.Migrator().HasTable(&model.RequestSettlement{}) {
			if err := model.InitRequestSettlementStore(); err != nil {
				return err
			}
		}
	}
	if common.AppComponent == common.ComponentMigrate {
		return nil
	}

	if err := service.InitTraceHandoff(); err != nil {
		return err
	}

	// 启动系统监控
	common.StartSystemMonitor()

	// Initialize i18n
	err = i18n.Init()
	if err != nil {
		common.SysError(common.LogText("failed to initialize i18n: %s", err.Error()))
		// Don't return error, i18n is not critical
	} else {
		common.SysLog(common.LogText("i18n initialized with languages: %s", strings.Join(i18n.SupportedLanguages(), ", ")))
	}
	// Register user language loader for lazy loading
	i18n.SetUserLangLoader(model.GetUserLanguage)

	// Load custom OAuth providers from database
	if common.ComponentEnabled(common.ComponentGateway) || common.AppComponent == common.ComponentManagement || common.AppComponent == common.ComponentJobs {
		err = oauth.LoadCustomProviders()
		if err != nil {
			common.SysError(common.LogText("failed to load custom OAuth providers: %s", err.Error()))
			// The node sync loads them again on its first tick.
			service.SyncTopicLoadFailed(model.SyncTopicOAuthProviders, err)
		}
	}

	return nil
}
