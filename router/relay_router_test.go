package router

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/pkg/networktest"
	"github.com/QuantumNous/new-api/plugins"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var networkTestUserSequence atomic.Int64

func TestNativeGeminiGenerationThroughAdvancedCustom(t *testing.T) {
	h := newRelayHarness(t)
	const modelPath = "/v1beta/models/gemini-2.5-flash:"
	const upstreamPath = "/v1beta/models/cpa-model:"
	const request = `{"contents":[{"role":"user","parts":[{"text":"你好，自我介绍一下"}]}]}`
	const reply = `{
		"candidates":[{"content":{"role":"model","parts":[{"thought":true,"text":"摘要"},{"text":"你好！\n我是助手。","thoughtSignature":"sig-test"}]},"finishReason":"STOP"}],
		"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":20,"totalTokenCount":120},
		"modelVersion":"cpa-model","responseId":"test-response","extra":{"value":9007199254740993}
	}`
	channel := h.newChannel(constant.ChannelTypeAdvancedCustom, "test-cpa-key")
	channel.Models = "gemini-2.5-flash"
	channel.ModelMapping = common.GetPointer(`{"gemini-2.5-flash":"cpa-model"}`)
	channel.SetOtherSettings(dto.ChannelOtherSettings{AdvancedCustom: &dto.AdvancedCustomConfig{Routes: []dto.AdvancedCustomRoute{{
		IncomingPath: "/v1beta/models/{model}:generateContent",
		UpstreamPath: "/v1beta/models/{model}:generateContent?tenant=test",
		Auth:         &dto.AdvancedCustomRouteAuth{Type: dto.AdvancedCustomAuthTypeQuery, Name: "key", Value: "{api_key}"},
	}}}})
	h.install(t, channel)
	oldRetries := common.RetryTimes
	common.RetryTimes = 0
	t.Cleanup(func() { common.RetryTimes = oldRetries })

	h.upstream.respond = respondWith(http.StatusOK, "application/json; charset=utf-8", reply)
	unary := h.post(t, modelPath+"generateContent", request)
	require.Equal(t, http.StatusOK, unary.status, unary.body)
	require.JSONEq(t, reply, unary.body)
	stream := h.post(t, modelPath+"streamGenerateContent", request)
	require.Equal(t, http.StatusOK, stream.status, stream.body)
	captured := h.upstream.captured()
	require.Len(t, captured, 2)
	assert.Equal(t, upstreamPath+"generateContent?key=test-cpa-key&tenant=test", captured[0].URL)
	assert.Equal(t, upstreamPath+"streamGenerateContent?alt=sse&key=test-cpa-key&tenant=test", captured[1].URL)
	assert.Equal(t, "text/event-stream", stream.header.Get("Content-Type"))
	line, ok := strings.CutPrefix(stream.body, "data: ")
	require.True(t, ok, "客户端应收到回答正文")
	line, ok = strings.CutSuffix(line, "\n\n")
	require.True(t, ok)
	assert.NotContains(t, line, "\n")
	require.JSONEq(t, reply, line)
	assert.Contains(t, line, "9007199254740993")
	assert.Positive(t, unary.quota)
	assert.Equal(t, unary.quota, stream.quota)
	assert.Equal(t, 100, stream.log.PromptTokens)
	assert.Equal(t, 20, stream.log.CompletionTokens)

	rows := service.RequestMonitorSnapshots()
	require.NotEmpty(t, rows)
	detail, ok := service.RequestMonitorDetail(rows[0].ID)
	require.True(t, ok)
	assert.Equal(t, channel.Id, detail.ChannelID)
	assert.Equal(t, "completed", detail.StreamOutcome)
	assert.Equal(t, len(stream.body), detail.Bytes)
	require.NotEmpty(t, detail.Bodies)
	body := detail.Bodies[len(detail.Bodies)-1]
	assert.Equal(t, "response", body.Direction)
	assert.Equal(t, stream.body, body.Content)

	t.Run("首帧在上游结束前到达", func(t *testing.T) {
		const first = `{"candidates":[{"content":{"parts":[{"text":"第一段"}]}}]}`
		const last = `{"candidates":[{"finishReason":"STOP"}]}`
		const usage = `{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":2,"totalTokenCount":12}}`
		release := make(chan struct{})
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		h.upstream.respond = func(w http.ResponseWriter, _ int, _ capturedRequest) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: "+first+"\n\n")
			w.(http.Flusher).Flush()
			<-release
			_, _ = io.WriteString(w, "data: "+last+"\n\ndata: "+usage+"\n\n")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.gateway.URL+modelPath+"streamGenerateContent", strings.NewReader(request))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Goog-Api-Key", relayTestToken)
		resp, err := h.gateway.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		reader := bufio.NewReader(resp.Body)
		data, err := reader.ReadString('\n')
		require.NoError(t, err)
		assert.Equal(t, "data: "+first+"\n", data)
		finish()
		rest, err := io.ReadAll(reader)
		require.NoError(t, err)
		assert.Equal(t, "\ndata: "+last+"\n\ndata: "+usage+"\n\n", string(rest))
		h.waitIdle(t)
	})

	t.Run("完整的提示拦截结果", func(t *testing.T) {
		const blocked = `{"promptFeedback":{"blockReason":"SAFETY"},"responseId":"blocked-1"}`
		h.upstream.respond = respondWith(http.StatusOK, "application/json", blocked)
		result := h.post(t, modelPath+"streamGenerateContent", request)
		require.Equal(t, http.StatusOK, result.status)
		assert.Equal(t, "data: "+blocked+"\n\n", result.body)
	})

	t.Run("首帧后的上游错误只回传一次", func(t *testing.T) {
		common.RetryTimes = 2
		t.Cleanup(func() { common.RetryTimes = 0 })
		const first = `{"candidates":[{"content":{"parts":[{"text":"已送达"}]}}]}`
		const failure = `{"error":{"code":"channel:upstream_busy","message":"CPA busy"}}`
		before := len(h.upstream.captured())
		h.upstream.respond = respondWith(http.StatusOK, "text/event-stream", "data: "+first+"\n\ndata: "+failure+"\n\n")
		result := h.post(t, modelPath+"streamGenerateContent", request)
		assert.Equal(t, http.StatusOK, result.status)
		frames := strings.Split(strings.TrimSuffix(result.body, "\n\n"), "\n\n")
		require.Len(t, frames, 2)
		assert.Equal(t, "data: "+first, frames[0])
		assert.Contains(t, frames[1], `"error"`)
		assert.Contains(t, frames[1], "CPA busy")
		assert.Len(t, h.upstream.captured(), before+1)
		assert.Zero(t, result.quota)
		rows := service.RequestMonitorSnapshots()
		require.NotEmpty(t, rows)
		assert.Equal(t, "failed", rows[0].State)
		assert.Equal(t, "failed", rows[0].StreamOutcome)
	})

	for _, tc := range []struct{ name, mime, data string }{
		{"空流", "text/event-stream", ": 心跳\n\ndata: [DONE]\n\n"},
		{"无效 JSON", "application/json", "{broken"},
		{"空对象", "application/json", "{}"},
		{"仅报告用量的完整响应", "application/json", `{"usageMetadata":{"totalTokenCount":120}}`},
		{"空错误字段", "application/json", `{"error":null}`},
		{"上游错误对象", "application/json", `{"error":{"code":"upstream_busy","message":"CPA busy"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.upstream.respond = respondWith(http.StatusOK, tc.mime, tc.data)
			result := h.post(t, modelPath+"streamGenerateContent", request)
			assert.Equal(t, http.StatusBadGateway, result.status, result.body)
			assert.Contains(t, result.body, `"error"`)
			if tc.name == "上游错误对象" {
				assert.Contains(t, result.body, "CPA busy")
			}
			assert.Zero(t, result.quota)
			rows := service.RequestMonitorSnapshots()
			require.NotEmpty(t, rows)
			assert.Equal(t, "failed", rows[0].State)
		})
	}
}

func TestNetworkTestRouteAuthenticationAndLimits(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, i18n.Init())
	engine := gin.New()
	engine.Use(middleware.RequestId())
	SetRelayRouter(engine)
	server := httptest.NewServer(engine)
	defer server.Close()
	endpoint := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/network-test?bytes=65536"
	dialer := websocket.Dialer{Subprotocols: []string{networktest.Subprotocol}, HandshakeTimeout: time.Second}
	newToken := func(userStatus, tokenStatus int, expires int64, ip *string) string {
		t.Helper()
		id := int(networkTestUserSequence.Add(1)) + 10000
		user := model.User{Id: id, Username: fmt.Sprintf("network-user-%d", id), AffCode: fmt.Sprint(id), Status: userStatus, Group: "default"}
		require.NoError(t, model.DB.Create(&user).Error)
		key := fmt.Sprintf("networktest%d", id)
		require.NoError(t, model.DB.Create(&model.Token{
			UserId: id, Key: key, Status: tokenStatus, ExpiredTime: expires,
			UnlimitedQuota: true, AllowIps: ip, ModelLimitsEnabled: true, ModelLimits: "no-test-model",
		}).Error)
		return key
	}
	blockedIP := "192.0.2.1"
	for _, tc := range []struct {
		name   string
		key    string
		query  string
		origin string
		status int
	}{
		{name: "缺少令牌", status: http.StatusUnauthorized},
		{name: "不接受查询参数中的令牌", query: "&key=" + newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil), status: http.StatusUnauthorized},
		{name: "过期令牌", key: newToken(common.UserStatusEnabled, common.TokenStatusEnabled, time.Now().Add(-time.Hour).Unix(), nil), status: http.StatusUnauthorized},
		{name: "禁用令牌", key: newToken(common.UserStatusEnabled, common.TokenStatusDisabled, -1, nil), status: http.StatusUnauthorized},
		{name: "禁用用户", key: newToken(common.UserStatusDisabled, common.TokenStatusEnabled, -1, nil), status: http.StatusForbidden},
		{name: "IP 不允许", key: newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, &blockedIP), status: http.StatusForbidden},
		{name: "跨站 Origin", key: newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil), origin: "https://untrusted.example", status: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := make(http.Header)
			if tc.key != "" {
				header.Set("Authorization", "Bearer "+tc.key)
			}
			if tc.origin != "" {
				header.Set("Origin", tc.origin)
			}
			conn, response, err := dialer.Dial(endpoint+tc.query, header)
			if conn != nil {
				_ = conn.Close()
			}
			require.Error(t, err)
			require.NotNil(t, response)
			defer response.Body.Close()
			assert.Equal(t, tc.status, response.StatusCode)
		})
	}

	t.Run("真实路由完成传输且不需要模型通道", func(t *testing.T) {
		key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
		conn, response, err := dialer.Dial(endpoint, http.Header{"Authorization": {"Bearer " + key}})
		require.NoError(t, err)
		defer conn.Close()
		assert.NotEmpty(t, response.Header.Get(common.RequestIdKey))
		assert.Empty(t, response.Header.Get("Sec-WebSocket-Extensions"))
		result, err := networktest.Run(conn, networktest.MinBytes, time.Second)
		require.NoError(t, err)
		assert.Equal(t, networktest.MinBytes, result.Bytes)
		assert.Positive(t, result.Upload)
		assert.Positive(t, result.Download)
	})

	t.Run("握手前拒绝超大测试", func(t *testing.T) {
		key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
		conn, response, err := dialer.Dial(strings.Replace(endpoint, "65536", "33554433", 1), http.Header{"Authorization": {"Bearer " + key}})
		if conn != nil {
			_ = conn.Close()
		}
		require.Error(t, err)
		require.NotNil(t, response)
		defer response.Body.Close()
		assert.Equal(t, http.StatusBadRequest, response.StatusCode)
	})

	t.Run("同用户并发连接受限", func(t *testing.T) {
		key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
		header := http.Header{"Authorization": {"Bearer " + key}}
		first, _, err := dialer.Dial(endpoint, header)
		require.NoError(t, err)
		defer first.Close()
		second, response, err := dialer.Dial(endpoint, header)
		if second != nil {
			_ = second.Close()
		}
		require.Error(t, err)
		require.NotNil(t, response)
		defer response.Body.Close()
		assert.Equal(t, http.StatusTooManyRequests, response.StatusCode)
		assert.NotEmpty(t, response.Header.Get("Retry-After"))
	})

	t.Run("调用频率受限", func(t *testing.T) {
		key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
		for i := range 4 {
			request, err := http.NewRequest(http.MethodGet, server.URL+"/v1/network-test?bytes=1", nil)
			require.NoError(t, err)
			request.Header.Set("Authorization", "Bearer "+key)
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			_ = response.Body.Close()
			if i < 3 {
				assert.Equal(t, http.StatusBadRequest, response.StatusCode)
			} else {
				assert.Equal(t, http.StatusTooManyRequests, response.StatusCode)
				assert.NotEmpty(t, response.Header.Get("Retry-After"))
			}
		}
	})

	t.Run("稳定性测试在连接期间重新验证访问权限", func(t *testing.T) {
		stabilityDialer := websocket.Dialer{Subprotocols: []string{networktest.StabilitySubprotocol}, HandshakeTimeout: time.Second}
		var connections []*websocket.Conn
		for _, change := range []string{"令牌禁用", "令牌过期", "用户禁用", "IP 变更"} {
			key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
			conn, response, err := stabilityDialer.Dial(strings.Replace(endpoint, "bytes=65536", "duration_ms=60000", 1), http.Header{"Authorization": {"Bearer " + key}})
			require.NoError(t, err)
			defer conn.Close()
			assert.NotEmpty(t, response.Header.Get(common.RequestIdKey))
			require.NoError(t, networktest.AwaitStabilityReady(conn, time.Second))
			_, err = networktest.ProbeStability(conn, 1, time.Second)
			require.NoError(t, err)
			connections = append(connections, conn)
			switch change {
			case "令牌禁用":
				require.NoError(t, model.DB.Model(&model.Token{}).Where("key = ?", key).Update("status", common.TokenStatusDisabled).Error)
			case "令牌过期":
				require.NoError(t, model.DB.Model(&model.Token{}).Where("key = ?", key).Update("expired_time", time.Now().Add(-time.Minute).Unix()).Error)
			case "用户禁用":
				var token model.Token
				require.NoError(t, model.DB.Where("key = ?", key).First(&token).Error)
				require.NoError(t, model.DB.Model(&model.User{}).Where("id = ?", token.UserId).Update("status", common.UserStatusDisabled).Error)
			case "IP 变更":
				require.NoError(t, model.DB.Model(&model.Token{}).Where("key = ?", key).Update("allow_ips", "192.0.2.1").Error)
			}
		}
		// 等待正常探测间隔，确保拒绝原因来自权限变更，而不是频率限制。
		<-time.After(networktest.StabilityInterval)
		for _, conn := range connections {
			_, err := networktest.ProbeStability(conn, 2, time.Second)
			var closeErr *websocket.CloseError
			require.ErrorAs(t, err, &closeErr)
			assert.Equal(t, websocket.ClosePolicyViolation, closeErr.Code)
			assert.Equal(t, "测试令牌已失效或访问被拒绝", closeErr.Text)
		}
	})

	t.Run("稳定性测试时长边界在握手前校验", func(t *testing.T) {
		key := newToken(common.UserStatusEnabled, common.TokenStatusEnabled, -1, nil)
		stabilityDialer := websocket.Dialer{Subprotocols: []string{networktest.StabilitySubprotocol}, HandshakeTimeout: time.Second}
		for _, milliseconds := range []string{"999", "86400001", "9223372036854775807"} {
			conn, response, err := stabilityDialer.Dial(strings.Replace(endpoint, "bytes=65536", "duration_ms="+milliseconds, 1), http.Header{"Authorization": {"Bearer " + key}})
			if conn != nil {
				_ = conn.Close()
			}
			require.Error(t, err)
			require.NotNil(t, response)
			_ = response.Body.Close()
			assert.Equal(t, http.StatusBadRequest, response.StatusCode)
		}
	})
}

func TestListModelsSupportsOpenAIAndGeminiAuthentication(t *testing.T) {
	setupRelayRouterTestDB(t)

	user := model.User{
		Username: "models-user",
		Status:   common.UserStatusEnabled,
		Group:    "default",
		Quota:    100,
	}
	require.NoError(t, model.DB.Create(&user).Error)
	require.NoError(t, model.DB.Create(&model.Token{
		UserId:         user.Id,
		Key:            "modelstestkey",
		Status:         common.TokenStatusEnabled,
		ExpiredTime:    -1,
		UnlimitedQuota: true,
	}).Error)

	engine := gin.New()
	SetRelayRouter(engine)

	tests := []struct {
		name           string
		path           string
		headerName     string
		expectedObject string
		expectedField  string
	}{
		{
			name:           "OpenAI bearer token",
			path:           "/v1/models",
			headerName:     "Authorization",
			expectedObject: "list",
			expectedField:  "data",
		},
		{
			name:          "Gemini API key header",
			path:          "/v1/models",
			headerName:    "x-goog-api-key",
			expectedField: "models",
		},
		{
			name:          "Gemini API key query",
			path:          "/v1/models?key=modelstestkey",
			expectedField: "models",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, test.path, nil)
			if test.headerName != "" {
				value := "modelstestkey"
				if test.headerName == "Authorization" {
					value = "Bearer " + value
				}
				request.Header.Set(test.headerName, value)
			}

			engine.ServeHTTP(recorder, request)

			require.Equal(t, http.StatusOK, recorder.Code)
			var payload map[string]any
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &payload))
			assert.Contains(t, payload, test.expectedField)
			assert.NotContains(t, payload, "error")
			if test.expectedObject != "" {
				assert.Equal(t, test.expectedObject, payload["object"])
			}
		})
	}
}

func TestGeminiRelayHandsLongRunningPredictionToPluginRoute(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, i18n.Init())
	user := model.User{Username: "veo-user", Status: common.UserStatusEnabled, Group: "default", Quota: 100}
	require.NoError(t, model.DB.Create(&user).Error)
	require.NoError(t, model.DB.Create(&model.Token{UserId: user.Id, Key: "veotestkey", Status: common.TokenStatusEnabled, ExpiredTime: -1, UnlimitedQuota: true}).Error)

	engine := gin.New()
	SetRelayRouter(engine)
	source, err := plugins.Source("google")
	require.NoError(t, err)
	registry := jsplugin.NewRegistry()
	_, err = registry.RegisterFactory(source, jsplugin.Options{Key: "google"})
	require.NoError(t, err)
	// The plugin route authenticates as in production, then names itself.
	handlers := func(generation *jsplugin.RoutingGeneration, group jsplugin.RouteGroup) []gin.HandlerFunc {
		production := productionPluginRouteHandlers(generation, group)
		return []gin.HandlerFunc{production[0], production[1], production[2], func(c *gin.Context) {
			c.String(http.StatusOK, "plugin %s for user %d", group.Bindings[0].Plugin.Meta.Key, c.GetInt("id"))
		}}
	}
	require.NoError(t, registry.SetGenerationPreparer(newPluginGenerationBuilder(engine.Routes(), nil, handlers).prepare))
	require.Empty(t, registry.RoutingErrors())
	previousRegistry := defaultPluginDispatcher.registry
	defaultPluginDispatcher.registry = registry
	t.Cleanup(func() { defaultPluginDispatcher.registry = previousRegistry })
	engine.NoRoute(defaultPluginDispatcher.dispatch)

	for _, testCase := range []struct {
		method   string
		path     string
		toPlugin bool
	}{
		{method: http.MethodPost, path: "/v1beta/models/veo-3.1-generate-preview:predictLongRunning", toPlugin: true},
		{method: http.MethodGet, path: "/v1beta/models/veo-3.1-generate-preview/operations/task_sample", toPlugin: true},
		{method: http.MethodPost, path: "/v1beta/models/gemini-2.5-flash:generateContent"},
	} {
		t.Run(testCase.path, func(t *testing.T) {
			request := httptest.NewRequest(testCase.method, testCase.path, strings.NewReader(`{}`))
			request.Header.Set("x-goog-api-key", "veotestkey")
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)

			if testCase.toPlugin {
				assert.Equal(t, fmt.Sprintf("plugin google for user %d", user.Id), recorder.Body.String())
				return
			}
			// The relay looks for a Gemini channel serving the model; there is none.
			assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
			assert.Contains(t, recorder.Body.String(), `"code":"model_not_found"`)
		})
	}
}

func TestGeminiRequestMonitorOnChannelSelectionFailure(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, i18n.Init())
	user := model.User{Username: "monitor-user", Status: common.UserStatusEnabled, Group: "svip", Quota: 100}
	require.NoError(t, model.DB.Create(&user).Error)
	const token = "monitorfixturekey"
	require.NoError(t, model.DB.Create(&model.Token{UserId: user.Id, Name: "antigravity", Key: token, Status: common.TokenStatusEnabled, ExpiredTime: -1, UnlimitedQuota: true}).Error)

	engine := gin.New()
	engine.Use(middleware.RequestId())
	SetRelayRouter(engine)
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)

	const raw = "{\n  \"contents\": [{\"parts\": [{\"text\": \"保留原文\"}]}]\n}"
	for _, tc := range []struct {
		name, path, input, incomplete string
		chunked, gzipBody             bool
	}{
		{name: "原始正文与模型动作", path: "/v1beta/models/gemini-4-neon:streamGenerateContent", input: raw},
		{name: "分块空正文", path: "/v1/models/gemini-4-neon:generateContent", chunked: true},
		{name: "超过监看上限的分块正文", path: "/v1beta/models/gemini-4-neon:generateContent", input: strings.Repeat("x", service.RequestMonitorBodyLimit+128), chunked: true, incomplete: "capture_limit"},
		{name: "压缩上传", path: "/v1beta/models/gemini-4-neon:generateContent", input: raw, gzipBody: true},
		{name: "压缩上传中断", path: "/v1beta/models/gemini-4-neon:generateContent", input: raw, gzipBody: true, incomplete: "unexpected_eof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var payload io.Reader = strings.NewReader(tc.input)
			if tc.gzipBody {
				var compressed bytes.Buffer
				w := gzip.NewWriter(&compressed)
				_, err := io.WriteString(w, tc.input)
				require.NoError(t, err)
				require.NoError(t, w.Close())
				if tc.incomplete != "" {
					compressed.Truncate(compressed.Len() - 1)
				}
				payload = &compressed
			}
			if tc.chunked {
				payload = io.NopCloser(payload)
			}
			req, err := http.NewRequest(http.MethodPost, server.URL+tc.path+"?key="+token+"&alt=sse", payload)
			require.NoError(t, err)
			if tc.gzipBody {
				req.Header.Set("Content-Encoding", "gzip")
			}
			req.Header.Set("Content-Type", "application/json")
			response, err := server.Client().Do(req)
			require.NoError(t, err)
			defer response.Body.Close()
			responseBody, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
			require.Contains(t, string(responseBody), `"code":"model_not_found"`)

			detail, ok := service.RequestMonitorDetail(response.Header.Get(common.RequestIdKey))
			require.True(t, ok)
			assert.Equal(t, tc.path, detail.Path)
			assert.Equal(t, "gemini-4-neon", detail.Model)
			assert.Equal(t, "antigravity", detail.TokenName)
			assert.Empty(t, detail.Upstreams)
			require.Len(t, detail.Bodies, 2)
			requestBody := detail.Bodies[0]
			assert.Equal(t, "request", requestBody.Direction)
			assert.Equal(t, "application/json", requestBody.ContentType)
			assert.Equal(t, tc.input[:min(len(tc.input), service.RequestMonitorBodyLimit)], requestBody.Content)
			assert.Equal(t, int64(min(len(tc.input), service.RequestMonitorBodyLimit+1)), requestBody.TotalBytes)
			assert.Equal(t, tc.incomplete, requestBody.IncompleteReason)
			assert.Equal(t, tc.incomplete != "", requestBody.Truncated)
			assert.Equal(t, "response", detail.Bodies[1].Direction)
			assert.Equal(t, string(responseBody), detail.Bodies[1].Content)
			diagnostic, err := common.Marshal(detail)
			require.NoError(t, err)
			assert.NotContains(t, string(diagnostic), token)
		})
	}
}

func setupRelayRouterTestDB(t *testing.T) {
	t.Helper()

	gin.SetMode(gin.TestMode)
	originalIsMasterNode := common.IsMasterNode
	originalRedisEnabled := common.RedisEnabled
	originalSQLitePath := common.SQLitePath
	originalMainDatabaseType := common.MainDatabaseType()
	originalLogDatabaseType := common.LogDatabaseType()
	originalSQLDSN, hadSQLDSN := os.LookupEnv("SQL_DSN")

	common.IsMasterNode = false
	common.RedisEnabled = false
	common.SQLitePath = fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	require.NoError(t, os.Setenv("SQL_DSN", "local"))
	require.NoError(t, model.InitDB())
	model.LOG_DB = model.DB
	require.NoError(t, model.DB.AutoMigrate(&model.User{}, &model.Token{}, &model.Ability{}))

	t.Cleanup(func() {
		if sqlDB, err := model.DB.DB(); err == nil {
			_ = sqlDB.Close()
		}
		common.IsMasterNode = originalIsMasterNode
		common.RedisEnabled = originalRedisEnabled
		common.SQLitePath = originalSQLitePath
		common.SetDatabaseTypes(originalMainDatabaseType, originalLogDatabaseType)
		if hadSQLDSN {
			require.NoError(t, os.Setenv("SQL_DSN", originalSQLDSN))
		} else {
			require.NoError(t, os.Unsetenv("SQL_DSN"))
		}
	})
}

// 验证真实路由、中间件和目录协议，避免只测试 JSON 拼装。
func TestCodexModelCatalog(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.Model{}))
	require.NoError(t, i18n.Init())
	originalSelfUseMode := operation_setting.SelfUseModeEnabled
	operation_setting.SelfUseModeEnabled = false
	t.Cleanup(func() { operation_setting.SelfUseModeEnabled = originalSelfUseMode })
	originalRatios := ratio_setting.ModelRatio2JSONString()
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(ratio_setting.DefaultModelRatio2JSONString()))
	t.Cleanup(func() { require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(originalRatios)) })
	require.True(t, helper.HasModelBillingConfig("gpt-5.6-sol"))
	require.True(t, helper.HasModelBillingConfig("gpt-5.6-terra"))
	require.False(t, helper.HasModelBillingConfig("gpt-daybreak-blue-latest"))

	user := model.User{Username: "codex-catalog-user", Status: common.UserStatusEnabled, Group: "default", Quota: 100}
	require.NoError(t, model.DB.Create(&user).Error)
	require.NoError(t, model.DB.Create(&[]model.Ability{
		{Group: "default", Model: "gpt-5.6-sol", ChannelId: 1, Enabled: true},
		{Group: "default", Model: "gpt-5.6-sol", ChannelId: 2, Enabled: true},
		{Group: "default", Model: "gpt-5.6-terra", ChannelId: 1, Enabled: true},
		{Group: "default", Model: "gpt-5.6-luna", ChannelId: 1, Enabled: false},
		{Group: "private", Model: "gpt-5.5", ChannelId: 1, Enabled: true},
		{Group: "default", Model: "gpt-image-1", ChannelId: 1, Enabled: true},
		{Group: "default", Model: "unknown-codex-model", ChannelId: 1, Enabled: true},
		{Group: "default", Model: "gpt-daybreak-blue-latest", ChannelId: 1, Enabled: true},
	}).Error)
	for _, token := range []model.Token{
		{Key: "catalogall"},
		{Key: "cataloglimited", ModelLimitsEnabled: true, ModelLimits: "gpt-5.6-sol,gpt-5.5"},
		{Key: "catalogempty", ModelLimitsEnabled: true},
	} {
		token.UserId = user.Id
		token.Status = common.TokenStatusEnabled
		token.ExpiredTime = -1
		token.UnlimitedQuota = true
		require.NoError(t, model.DB.Create(&token).Error)
	}
	require.NoError(t, model.DB.Create(&model.Token{UserId: user.Id, Key: "catalogexpired", Status: common.TokenStatusEnabled, ExpiredTime: 1, UnlimitedQuota: true}).Error)
	require.NoError(t, model.DB.Create(&model.Token{UserId: user.Id, Key: "catalogdisabled", Status: common.TokenStatusDisabled, ExpiredTime: -1, UnlimitedQuota: true}).Error)

	engine := gin.New()
	SetRelayRouter(engine)
	for _, tc := range []struct {
		name    string
		key     string
		status  int
		models  []string
		selfUse bool
	}{
		{name: "可见目录", key: "catalogall", status: http.StatusOK, models: []string{"gpt-5.6-sol", "gpt-5.6-terra"}},
		{name: "令牌限制与分组隔离", key: "cataloglimited", status: http.StatusOK, models: []string{"gpt-5.6-sol"}},
		{name: "空白名单返回空数组", key: "catalogempty", status: http.StatusOK, models: []string{}},
		{name: "自用模式允许未定价模型", key: "catalogall", status: http.StatusOK, selfUse: true, models: []string{"gpt-5.6-sol", "gpt-5.6-terra", "gpt-daybreak-blue-latest"}},
		{name: "缺少令牌", status: http.StatusUnauthorized},
		{name: "无效令牌", key: "invalid", status: http.StatusUnauthorized},
		{name: "过期令牌", key: "catalogexpired", status: http.StatusUnauthorized},
		{name: "停用令牌", key: "catalogdisabled", status: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			operation_setting.SelfUseModeEnabled = tc.selfUse
			request := httptest.NewRequest(http.MethodGet, "/v1/codex/models?client_version=0.166.0", nil)
			if tc.key != "" {
				request.Header.Set("Authorization", "Bearer sk-"+tc.key)
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			require.Equal(t, tc.status, recorder.Code, recorder.Body.String())
			assert.Contains(t, recorder.Header().Get("Cache-Control"), "no-store")
			var payload map[string]any
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &payload))
			if tc.status != http.StatusOK {
				assert.Contains(t, payload, "error")
				assert.NotContains(t, payload, "models")
				return
			}
			assert.Len(t, payload, 1)
			models, ok := payload["models"].([]any)
			require.True(t, ok, "models 必须是数组，不能为 null")
			slugs := make([]string, 0, len(models))
			for _, item := range models {
				entry := item.(map[string]any)
				slug := entry["slug"].(string)
				slugs = append(slugs, slug)
				for _, key := range []string{"display_name", "description", "supported_reasoning_levels", "shell_type", "visibility", "supported_in_api", "priority", "support_verbosity", "truncation_policy", "experimental_supported_tools", "input_modalities", "context_window"} {
					assert.Contains(t, entry, key)
				}
				assert.Equal(t, true, entry["supported_in_api"])
				assert.Equal(t, false, entry["prefer_websockets"])
				assert.Equal(t, false, entry["use_responses_lite"])
				assert.Equal(t, false, entry["supports_reasoning_effort_updates"])
				assert.NotEmpty(t, entry["base_instructions"])
				assert.Equal(t, entry["base_instructions"], entry["model_messages"].(map[string]any)["instructions_template"])
				levels := entry["supported_reasoning_levels"].([]any)
				efforts := make([]string, 0, len(levels))
				for _, level := range levels {
					efforts = append(efforts, level.(map[string]any)["effort"].(string))
				}
				assert.Contains(t, efforts, entry["default_reasoning_level"])
				if slug == "gpt-5.6-sol" {
					assert.Equal(t, []string{"low", "medium", "high", "xhigh", "max", "ultra"}, efforts)
					assert.Equal(t, float64(272000), entry["context_window"])
				}
			}
			assert.Equal(t, tc.models, slugs)
		})
	}
}
