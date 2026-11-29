// Package geminiws 定义本机代理和网关之间的 Gemini WebSocket 协议。
package geminiws

import (
	"net/http"
	"strings"
	"time"
)

const (
	ModelsPath         = "/v1beta/models"
	Path               = ModelsPath + "/ws"
	Subprotocol        = "new-api.gemini.v1"
	End                = "end"
	MaxBodyHeader      = "X-Gemini-Ws-Max-Body-Bytes"
	MaxMetadataBytes   = 16 << 10
	DefaultBodyBytes   = 128 << 20
	ResponseChunkBytes = 64 << 10
	PingInterval       = 10 * time.Second
	PingTimeout        = 4 * PingInterval
)

// 每次调用发送一条文本请求头和一条二进制请求体。响应依次发送文本响应头、
// 零条或多条二进制正文，以及一条 End 文本消息。收到 End 后可发送下一次请求。
type Request struct {
	Method          string `json:"method"`
	Path            string `json:"path"`
	Query           string `json:"query,omitempty"`
	Accept          string `json:"accept,omitempty"`
	ContentType     string `json:"content_type,omitempty"`
	ContentEncoding string `json:"content_encoding,omitempty"`
	UserAgent       string `json:"user_agent,omitempty"`
}

type Response struct {
	Status int         `json:"status"`
	Header http.Header `json:"header,omitempty"`
}

func Supports(method, path string) bool {
	if method == http.MethodGet {
		return path == ModelsPath
	}
	if method != http.MethodPost {
		return false
	}
	suffix, ok := strings.CutPrefix(path, ModelsPath+"/")
	if !ok {
		return false
	}
	model, action, ok := strings.Cut(suffix, ":")
	return ok && model != "" && !strings.ContainsAny(model, "/\\?#\r\n\t") &&
		(action == "generateContent" || action == "streamGenerateContent")
}
