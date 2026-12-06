package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-ping/ping"
	"gopkg.in/yaml.v3"
)

// TelegramConfig 定义 Telegram 通知配置
type TelegramConfig struct {
	Enabled  bool   `yaml:"enabled"`
	BotToken string `yaml:"bot_token"`
	ChatID   string `yaml:"chat_id"`
}

type NotificationConfig struct {
	Telegram TelegramConfig `yaml:"telegram"`
}

// DefaultTargetConfig 定义某类监控类型的默认配置
type DefaultTargetConfig struct {
	NormalInterval int    `yaml:"normal_interval"`
	RetryInterval  int    `yaml:"retry_interval"`
	FailThreshold  int    `yaml:"fail_threshold"`
	Action         string `yaml:"action"`
	Method         string `yaml:"method"`
	ExpectedCodes  []int  `yaml:"expected_codes"`
}

type DefaultsConfig struct {
	Ping DefaultTargetConfig `yaml:"ping"`
	URL  DefaultTargetConfig `yaml:"url"`
	TCP  DefaultTargetConfig `yaml:"tcp"`
}

// TargetConfig 定义单个监控目标
type TargetConfig struct {
	Type   string `yaml:"type"`
	Target string `yaml:"target"`
	// IP             string `yaml:"ip"`
	// URL            string `yaml:"url"`
	// Address        string `yaml:"address"` // tcp 探测
	Name           string `yaml:"name"`
	Method         string `yaml:"method"`
	ExpectedCodes  []int  `yaml:"expected_codes"`
	Keyword        string `yaml:"keyword"`
	NormalInterval int    `yaml:"normal_interval"`
	RetryInterval  int    `yaml:"retry_interval"`
	FailThreshold  int    `yaml:"fail_threshold"`
	Action         string `yaml:"action"`
	ContentLength  int    `yaml:"content_length"`
	ContentType    string `yaml:"content_type"`
}

// Config 对应整个 yaml 配置文件
type Config struct {
	Notification NotificationConfig `yaml:"notification"`
	Defaults     DefaultsConfig     `yaml:"defaults"`
	Targets      []TargetConfig     `yaml:"targets"`
}

// MonitorManager 管理所有动态运行的监控任务与全局配置快照
type MonitorManager struct {
	mu           sync.Mutex
	activeTasks  map[string]context.CancelFunc
	configPath   string
	globalConfig Config
	//
	taskConfigs map[string]TargetConfig
	wg          sync.WaitGroup
}

func NewMonitorManager(configPath string) *MonitorManager {
	return &MonitorManager{
		activeTasks: make(map[string]context.CancelFunc),
		taskConfigs: make(map[string]TargetConfig),
		configPath:  configPath,
	}
}

// 读取并解析配置文件，同时应用“默认配置继承与覆盖”逻辑
func (m *MonitorManager) loadAndHydrateConfig() (Config, error) {
	data, err := os.ReadFile(m.configPath)
	if err != nil {
		return Config{}, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, err
	}

	// 针对每个 Target 继承 defaults 并做空值兜底
	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if t.Type == "ping" {
			def := cfg.Defaults.Ping
			if t.NormalInterval == 0 {
				t.NormalInterval = def.NormalInterval
			}
			if t.RetryInterval == 0 {
				t.RetryInterval = def.RetryInterval
			}
			if t.FailThreshold == 0 {
				t.FailThreshold = def.FailThreshold
			}
			if t.Action == "" {
				t.Action = def.Action
			}
		} else if t.Type == "url" {
			def := cfg.Defaults.URL
			if t.NormalInterval == 0 {
				t.NormalInterval = def.NormalInterval
			}
			if t.RetryInterval == 0 {
				t.RetryInterval = def.RetryInterval
			}
			if t.FailThreshold == 0 {
				t.FailThreshold = def.FailThreshold
			}
			if t.Action == "" {
				t.Action = def.Action
			}
			if t.Method == "" {
				t.Method = def.Method
			}
			if len(t.ExpectedCodes) == 0 {
				t.ExpectedCodes = def.ExpectedCodes
			}
		} else if t.Type == "tcp" {
			def := cfg.Defaults.TCP
			if t.NormalInterval == 0 {
				t.NormalInterval = def.NormalInterval
			}
			if t.RetryInterval == 0 {
				t.RetryInterval = def.RetryInterval
			}
			if t.FailThreshold == 0 {
				t.FailThreshold = def.FailThreshold
			}
			if t.Action == "" {
				t.Action = def.Action
			}
		}

		// 终极兜底默认值
		if t.NormalInterval <= 0 {
			t.NormalInterval = 10
		}
		if t.RetryInterval <= 0 {
			t.RetryInterval = 2
		}
		if t.FailThreshold <= 0 {
			t.FailThreshold = 3
		}
		if t.Action == "" {
			t.Action = "send_alert"
		}
		if t.Type == "url" && t.Method == "" {
			t.Method = "GET"
		}
		if t.Type == "url" && len(t.ExpectedCodes) == 0 {
			t.ExpectedCodes = []int{200}
		}
	}

	return cfg, nil
}

// 发送 Telegram 通知
func (m *MonitorManager) sendTelegram(message string) {
	m.mu.Lock()
	tgCfg := m.globalConfig.Notification.Telegram
	m.mu.Unlock()

	if !tgCfg.Enabled {
		log.Printf("🆘 通知未启用，本次消息未送达")
		return
	}

	if tgCfg.BotToken == "" || tgCfg.ChatID == "" {
		log.Printf("[Telegram] 配置不完整，无法发送通知")
		return
	}

	apiURL := fmt.Sprintf(
		"https://api.telegram.org/bot%s/sendMessage",
		tgCfg.BotToken,
	)

	payload := map[string]string{
		"chat_id":    tgCfg.ChatID,
		"text":       message,
		"parse_mode": "Markdown",
	}

	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[Telegram] JSON 编码失败: %v", err)
		return
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		apiURL,
		bytes.NewReader(body),
	)
	if err != nil {
		log.Printf("[Telegram] 创建请求失败: %v", err)
		return
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("[Telegram] 请求失败: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("[Telegram] HTTP 状态异常: %s", resp.Status)
		return
	}

	var result struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		log.Printf("[Telegram] 响应解析失败: %v", err)
		return
	}

	if !result.OK {
		log.Printf("[Telegram] 发送失败: %s", result.Description)
	}
}

func (m *MonitorManager) Stop() {
	m.mu.Lock()

	cancels := make([]context.CancelFunc, 0, len(m.activeTasks))
	for _, cancel := range m.activeTasks {
		cancels = append(cancels, cancel)
	}

	m.activeTasks = make(map[string]context.CancelFunc)
	m.taskConfigs = make(map[string]TargetConfig)

	m.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}

	m.wg.Wait()
}

// Ping 探活实现（返回：成功与否，详细原因）
func checkPing(ip string) (bool, string) {
	pinger, err := ping.NewPinger(ip)
	if err != nil {
		return false, fmt.Sprintf("init pinger error: %v", err)
	}
	pinger.SetPrivileged(true)
	pinger.Count = 1
	pinger.Timeout = 2 * time.Second
	if err := pinger.Run(); err != nil {
		return false, "ping execution failed (timeout or network unreachable)"
	}
	if pinger.Statistics().PacketsRecv > 0 {
		return true, ""
	}
	return false, "packet loss (0 packets received)"
}

// TCP 探活实现（返回：成功与否，详细原因）
func checkTCP(address string) (bool, string) {
	conn, err := net.DialTimeout(
		"tcp",
		address,
		3*time.Second,
	)
	if err != nil {
		errStr := err.Error()
		if strings.Contains(errStr, "timeout") {
			return false, "TCP connection timeout"
		}
		return false, fmt.Sprintf("TCP connection refused: %v", err)
	}

	conn.Close()
	return true, ""
}

// URL 探活实现（返回：成功与否，详细原因）
func checkURL_v0(cfg TargetConfig) (bool, string) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		cfg.Method,
		cfg.Target,
		nil,
	)
	if err != nil {
		return false, fmt.Sprintf("invalid request: %v", err)
	}

	req.Header.Set("User-Agent", "Go-Net-Monitor/3.0")

	client := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			// 保留原始请求地址的状态码语义，不跟随重定向。
			return http.ErrUseLastResponse
		},
	}

	resp, err := client.Do(req)
	if err != nil {
		errStr := err.Error()
		if ctx.Err() == context.DeadlineExceeded || strings.Contains(errStr, "timeout") {
			return false, "request timeout"
		}
		if strings.Contains(errStr, "tls") || strings.Contains(errStr, "certificate") {
			return false, fmt.Sprintf("TLS certificate error: %v", err)
		}
		if strings.Contains(errStr, "no such host") || strings.Contains(errStr, "dns") {
			return false, "DNS resolution failed"
		}
		return false, fmt.Sprintf("connection failed: %v", err)
	}
	defer resp.Body.Close()

	validCode := false
	for _, code := range cfg.ExpectedCodes {
		if resp.StatusCode == code {
			validCode = true
			break
		}
	}

	if !validCode {
		return false, fmt.Sprintf("HTTP status %d, expected %v", resp.StatusCode, cfg.ExpectedCodes)
	}

	if cfg.Keyword != "" {
		// 最多读取 1 MiB，避免异常响应占用过多内存。
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return false, "failed to read response body"
		}

		if !strings.Contains(string(body), cfg.Keyword) {
			return false, "keyword not found"
		}
	}

	return true, ""
}

// URL 探活实现（支持自动跟随 HTTP 重定向）
func checkURL(cfg TargetConfig) (bool, string) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		cfg.Method,
		cfg.Target,
		nil,
	)
	if err != nil {
		return false, fmt.Sprintf("invalid request: %v", err)
	}

	req.Header.Set("User-Agent", "Net-Monitor/3.0")

	// 【修改点】：使用标准库默认的重定向策略（默认自动最多跟随 10 次重定向）
	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	resp, err := client.Do(req)
	if err != nil {
		errStr := err.Error()
		if ctx.Err() == context.DeadlineExceeded || strings.Contains(errStr, "timeout") {
			return false, "request timeout"
		}
		if strings.Contains(errStr, "tls") || strings.Contains(errStr, "certificate") {
			return false, fmt.Sprintf("TLS certificate error: %v", err)
		}
		if strings.Contains(errStr, "no such host") || strings.Contains(errStr, "dns") {
			return false, "DNS resolution failed"
		}
		return false, fmt.Sprintf("connection failed: %v", err)
	}
	defer resp.Body.Close()

	validCode := false
	for _, code := range cfg.ExpectedCodes {
		// 此时的 resp.StatusCode 是最终跳转到达页面返回的状态码
		if resp.StatusCode == code {
			validCode = true
			break
		}
	}

	if !validCode {
		return false, fmt.Sprintf("HTTP status %d, expected %v", resp.StatusCode, cfg.ExpectedCodes)
	}

	if cfg.Keyword != "" {
		// 最多读取 1 MiB，避免异常响应占用过多内存。
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return false, "failed to read response body"
		}

		if !strings.Contains(string(body), cfg.Keyword) {
			return false, "keyword not found"
		}
	}

	if cfg.ContentType != "" {
		contentType := resp.Header.Get("Content-Type")
		if contentType != cfg.ContentType {
			return false, fmt.Sprintf("Response Content-Type %s, expected %s", contentType, cfg.ContentType)
		}
	}

	if cfg.ContentLength > 0 {
		contentLength := resp.Header.Get("Content-Length")
		resSize, _ := strconv.Atoi(contentLength)
		if resSize < cfg.ContentLength {
			return false, fmt.Sprintf("Response Content-Length %d, expected >= %d", resSize, cfg.ContentLength)
		}
	}

	return true, ""
}

// 统一的检查分发入口
func checkTarget(target TargetConfig) (bool, string) {
	switch target.Type {
	case "ping":
		return checkPing(target.Target)
	case "url":
		return checkURL(target)
	case "tcp":
		return checkTCP(target.Target)
	default:
		return false, fmt.Sprintf("unknown target type: %s", target.Type)
	}
}

func getTargetKey(t TargetConfig) string {
	switch t.Type {
	case "ping":
		return "ping:" + t.Target
	case "url":
		return "url:" + t.Target
	case "tcp":
		return "tcp:" + t.Target
	default:
		return "unknown:" + t.Type
	}
}

// 单个目标的监控循环（包含防风暴状态机、故障持续时间统计及精准失败原因）
func (m *MonitorManager) runMonitor(ctx context.Context, target TargetConfig) {
	normalDur := time.Duration(target.NormalInterval) * time.Second
	retryDur := time.Duration(target.RetryInterval) * time.Second

	currentInterval := normalDur
	failCount := 0
	hasTriggered := false       // 状态标记：记录是否已经触发过正式报警/回避动作
	var failStartTime time.Time // 记录故障开始的时间点
	var lastReason string       // 记录最近一次失败的具体原因

	identifier := target.Target
	switch target.Type {
	case "url":
		identifier = target.Target
	case "tcp":
		identifier = target.Target
	}

	log.Printf("启动监控任务 [%s] %s (%s) | 正常间隔: %ds, 重试间隔: %ds, 阈值: %d",
		strings.ToUpper(target.Type), target.Name, identifier, target.NormalInterval, target.RetryInterval, target.FailThreshold)

	doCheck := func() {
		if ctx.Err() != nil {
			return
		}

		success, reason := checkTarget(target)

		if success {
			// 恢复逻辑
			if hasTriggered {
				// 计算故障持续时间
				duration := time.Since(failStartTime).Round(time.Second)

				// 真故障恢复：发送恢复通知（带持续时间），并重置状态
				msg := fmt.Sprintf("🟢 *【恢复通知】*\n资产: `%s`\n目标: `%s`\n状态: 已恢复正常运行。\n⏱ 故障持续时间: `%v`",
					target.Name, identifier, duration)
				log.Println(msg)
				m.sendTelegram(msg)
			} else if failCount > 0 {
				// 小抖动恢复：未达到报警阈值，静默恢复，不扰人
				log.Printf("[静默恢复] 目标 [%s] %s (%s) 偶发抖动已自动恢复。", strings.ToUpper(target.Type), target.Name, identifier)
			}

			failCount = 0
			hasTriggered = false
			failStartTime = time.Time{} // 清空故障时间
			lastReason = ""
			currentInterval = normalDur
		} else {
			// 如果是刚开始失败（由正常转为失败的第一轮），记录故障起始时间
			if failCount == 0 {
				failStartTime = time.Now()
			}

			lastReason = reason
			failCount++
			log.Printf("[探测失败] 目标 [%s] %s (%s) 连续失败: %d/%d | 原因: %s",
				strings.ToUpper(target.Type), target.Name, identifier, failCount, target.FailThreshold, reason)

			currentInterval = retryDur // 进入快速重试

			// 达到失败阈值
			if failCount >= target.FailThreshold {
				if !hasTriggered {
					// 真故障：精准报警一次，并带上详细原因
					hasTriggered = true
					msg := fmt.Sprintf("🚨 *【故障报警】*\n资产: `%s`\n目标: `%s`\n状态: 连续失败达到阈值 `%d`\n触发动作: `%s`\n❌ *原因*: `%s`",
						target.Name, identifier, target.FailThreshold, target.Action, lastReason)
					log.Println(msg)
					m.sendTelegram(msg)
				} else {
					// 故障持续期间：抑制重复轰炸，仅记录内部日志
					log.Printf("[告警抑制] 目标 %s 处于持续故障中 (原因: %s)，已忽略重复Action", target.Name, lastReason)
				}
			}
		}
	}

	// 启动时先立刻执行第一轮探测
	doCheck()

	// 定时循环等待
	for {
		select {
		case <-ctx.Done():
			log.Printf("监控任务已终止: %s", target.Name)
			return
		case <-time.After(currentInterval):
			doCheck()
		}
	}
}

func validateConfig(cfg Config) error {
	seen := make(map[string]bool)

	for i, t := range cfg.Targets {
		key := getTargetKey(t)

		if t.Name == "" {
			return fmt.Errorf("targets[%d]: name 不能为空", i)
		}

		if seen[key] {
			return fmt.Errorf("targets[%d]: 重复监控目标 %s", i, key)
		}
		seen[key] = true

		switch t.Type {
		case "ping":
			if net.ParseIP(t.Target) == nil {
				return fmt.Errorf("目标 %q: 无效 IP 地址 %q", t.Name, t.Target)
			}

		case "url":
			u, err := url.ParseRequestURI(t.Target)
			if err != nil || u.Host == "" ||
				(u.Scheme != "http" && u.Scheme != "https") {
				return fmt.Errorf("目标 %q: 无效 URL %q", t.Name, t.Target)
			}

			if t.Method != http.MethodGet &&
				t.Method != http.MethodHead &&
				t.Method != http.MethodPost {
				return fmt.Errorf("目标 %q: 不支持的 HTTP 方法 %q", t.Name, t.Method)
			}

			if len(t.ExpectedCodes) == 0 {
				return fmt.Errorf("目标 %q: expected_codes 不能为空", t.Name)
			}

			for _, code := range t.ExpectedCodes {
				if code < 100 || code > 599 {
					return fmt.Errorf("目标 %q: 无效 HTTP 状态码 %d", t.Name, code)
				}
			}

		case "tcp":
			host, port, err := net.SplitHostPort(t.Target)
			if err != nil || host == "" || port == "" {
				return fmt.Errorf(
					"目标 %q: 无效 TCP 地址 %q，格式应为 host:port",
					t.Name,
					t.Target,
				)
			}

			p, err := strconv.Atoi(port)
			if err != nil || p < 1 || p > 65535 {
				return fmt.Errorf(
					"目标 %q: 无效 TCP 端口 %q",
					t.Name,
					port,
				)
			}

		default:
			return fmt.Errorf("目标 %q: 不支持的监控类型 %q", t.Name, t.Type)
		}

		if t.NormalInterval <= 0 {
			return fmt.Errorf("目标 %q: normal_interval 必须大于 0", t.Name)
		}

		if t.RetryInterval <= 0 {
			return fmt.Errorf("目标 %q: retry_interval 必须大于 0", t.Name)
		}

		if t.FailThreshold <= 0 {
			return fmt.Errorf("目标 %q: fail_threshold 必须大于 0", t.Name)
		}
	}

	return nil
}

func (m *MonitorManager) SyncConfig() error {
	newCfg, err := m.loadAndHydrateConfig()
	if err != nil {
		return err
	}

	// 先校验新配置，校验通过后才应用。
	if err := validateConfig(newCfg); err != nil {
		return err
	}

	newTasks := make(map[string]TargetConfig, len(newCfg.Targets))
	for _, t := range newCfg.Targets {
		key := getTargetKey(t)

		if _, exists := newTasks[key]; exists {
			return fmt.Errorf("重复的监控目标: %s", key)
		}

		newTasks[key] = t
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// 更新通知配置。
	m.globalConfig = newCfg

	// 删除已经移除的任务，重启配置发生变化的任务。
	for key, cancel := range m.activeTasks {
		newTarget, exists := newTasks[key]

		if !exists {
			log.Printf("配置变更：停止任务 %s", key)
			cancel()
			delete(m.activeTasks, key)
			delete(m.taskConfigs, key)
			continue
		}

		if !reflect.DeepEqual(m.taskConfigs[key], newTarget) {
			log.Printf("配置变更：重启任务 %s", key)
			cancel()
			delete(m.activeTasks, key)
			delete(m.taskConfigs, key)
		}
	}

	// 启动新增任务和刚刚取消的旧任务对应的新版本。
	for key, target := range newTasks {
		if _, exists := m.activeTasks[key]; exists {
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())

		m.activeTasks[key] = cancel
		m.taskConfigs[key] = target

		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.runMonitor(ctx, target)
		}()
	}

	return nil
}

func main() {
	log.Println("网络应用监控服务启动...")

	configFile := "config.yaml"
	manager := NewMonitorManager(configFile)

	// 初始加载
	if err := manager.SyncConfig(); err != nil {
		log.Fatalf("初始化配置失败: %v", err)
	}

	stopReload := make(chan struct{})
	reloadDone := make(chan struct{})
	go func() {
		defer close(reloadDone)

		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-stopReload:
				return

			case <-ticker.C:
				if err := manager.SyncConfig(); err != nil {
					log.Printf("热更新配置文件失败: %v", err)
				}
			}
		}
	}()

	// 优雅退出监听
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)

	<-sigChan

	log.Println("收到终止信号，正在关闭监控任务...")

	close(stopReload)
	<-reloadDone
	manager.Stop()

	log.Println("监控任务已全部退出")
}
