package main

import (
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"

	"github.com/QuantumNous/new-api/pkg/geminiws"
)

// Gemini 客户端会在基础地址后追加 /v1beta，兼容共用 Codex 的 /v1 地址。
func geminiModelsPath(requestPath string) string {
	if suffix, ok := strings.CutPrefix(requestPath, "/v1/v1beta/"); ok {
		requestPath = "/v1beta/" + suffix
	}
	if requestPath == geminiws.ModelsPath || strings.HasPrefix(requestPath, geminiws.ModelsPath+"/") {
		return requestPath
	}
	return ""
}

func (p *proxy) forwardGemini(w http.ResponseWriter, r *http.Request, modelsPath string) {
	if path.Clean(modelsPath) != strings.TrimSuffix(modelsPath, "/") {
		http.Error(w, "Gemini 请求路径无效", http.StatusBadRequest)
		return
	}
	target := *p.baseURL
	if target.Scheme != "https" && !(target.Scheme == "http" && localHost(target.Hostname())) {
		http.Error(w, "Gemini 远程上游必须使用 HTTPS", http.StatusBadGateway)
		return
	}
	mount := strings.TrimSuffix(strings.TrimSuffix(target.Path, "/"), "/v1")
	target.Path = mount + modelsPath
	target.RawPath = ""
	target.RawQuery = r.URL.RawQuery
	query, err := url.ParseQuery(target.RawQuery)
	if err != nil {
		http.Error(w, "Gemini 查询参数无效", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("X-Goog-Api-Key")
	if query.Has("key") {
		if key == "" {
			key = query.Get("key")
		}
		query.Del("key")
		target.RawQuery = query.Encode()
	}
	if geminiws.Supports(r.Method, modelsPath) {
		p.forwardGeminiWebSocket(w, r, target, modelsPath, key)
		return
	}
	p.logf("HTTP %s %s -> %s%s", r.Method, r.URL.Path, target.Host, target.Path)
	// ReverseProxy 会实时刷新 SSE，并通过 RoundTripper 向指定上游发出单次请求。
	relay := httputil.ReverseProxy{
		Transport: p.client.Transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL = &target
			pr.Out.Host = target.Host
			pr.Out.Header = forwardedHeaders(r)
			if key != "" {
				pr.Out.Header.Set("X-Goog-Api-Key", key)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			p.logf("HTTP response %d for %s %s", resp.StatusCode, r.Method, r.URL.Path)
			if resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.Header.Get("Location") != "" {
				return errors.New("Gemini 上游返回重定向")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			p.logf("Gemini 上游请求失败：%v", err)
			http.Error(w, "Gemini 上游请求失败", http.StatusBadGateway)
		},
	}
	relay.ServeHTTP(w, r)
}
