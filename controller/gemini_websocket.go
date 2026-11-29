// Gemini 的 WebSocket 入口将每次调用交回普通 HTTP 路由。
package controller

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/pkg/geminiws"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"golang.org/x/net/http/httpguts"
)

var geminiWSUpgrader = websocket.Upgrader{
	Subprotocols:     []string{geminiws.Subprotocol},
	HandshakeTimeout: 10 * time.Second,
}

type geminiWSCall struct {
	request geminiws.Request
	body    []byte
}

func GeminiWebSocket(c *gin.Context, handler http.Handler) {
	if c.Request.URL.RawQuery != "" || !slices.Contains(websocket.Subprotocols(c.Request), geminiws.Subprotocol) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Gemini WebSocket requires the supported subprotocol and header authentication"})
		return
	}
	bodyLimit := int64(geminiws.DefaultBodyBytes)
	if constant.MaxRequestBodyMB > 0 {
		bodyLimit = int64(constant.MaxRequestBodyMB) << 20
	}
	upgradeHeaders := http.Header{
		common.RequestIdKey:    {c.GetString(common.RequestIdKey)},
		geminiws.MaxBodyHeader: {strconv.FormatInt(bodyLimit, 10)},
	}
	conn, err := geminiWSUpgrader.Upgrade(c.Writer, c.Request, upgradeHeaders)
	if err != nil {
		return
	}
	service.MonitorWSConnected(c)

	ctx, cancel := context.WithCancel(c.Request.Context())
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	calls := make(chan geminiWSCall, 1)
	readerDone := make(chan struct{})
	var busy atomic.Bool
	go func() {
		defer close(readerDone)
		defer cancel()
		readGeminiWSCalls(ctx, conn, bodyLimit, &busy, calls)
	}()
	defer func() {
		cancel()
		_ = conn.Close()
		<-readerDone
	}()

	// 后续调用沿用握手身份和可信客户端 IP，并重新执行原路由的中间件。
	requestCtx := service.WithMonitorWSParent(ctx)
	authorization := c.GetHeader("Authorization")
	remoteAddr := net.JoinHostPort(c.ClientIP(), "0")
	host, tlsState := c.Request.Host, c.Request.TLS
	send := func(kind int, data []byte) error {
		err := conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
		if err == nil {
			err = conn.WriteMessage(kind, data)
		}
		service.MonitorWSMessage(ctx, "client", false, len(data), err)
		if err != nil {
			cancel()
		}
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return
		case call := <-calls:
			if ctx.Err() != nil {
				return
			}
			in := call.request
			target := url.URL{Path: in.Path, RawQuery: in.Query}
			req, err := http.NewRequestWithContext(requestCtx, in.Method, target.RequestURI(), bytes.NewReader(call.body))
			if err != nil {
				return
			}
			req.RemoteAddr = remoteAddr
			req.Host = host
			req.TLS = tlsState
			req.RequestURI = target.RequestURI()
			req.Header.Set("Authorization", authorization)
			for name, value := range map[string]string{
				"Accept": in.Accept, "Content-Type": in.ContentType,
				"Content-Encoding": in.ContentEncoding, "User-Agent": in.UserAgent,
			} {
				if value != "" {
					req.Header.Set(name, value)
				}
			}
			response := &geminiWSResponse{header: make(http.Header), send: send}
			handler.ServeHTTP(response, req)
			response.Flush()
			if response.err != nil || ctx.Err() != nil {
				return
			}
			busy.Store(false)
			if send(websocket.TextMessage, []byte(geminiws.End)) != nil {
				return
			}
		}
	}
}

func readGeminiWSCalls(ctx context.Context, conn *websocket.Conn, bodyLimit int64, busy *atomic.Bool, calls chan<- geminiWSCall) {
	defaultPing := conn.PingHandler()
	refreshDeadline := func() error {
		return conn.SetReadDeadline(time.Now().Add(geminiws.PingTimeout))
	}
	conn.SetPingHandler(func(payload string) error {
		if err := refreshDeadline(); err != nil {
			return err
		}
		return defaultPing(payload)
	})
	if refreshDeadline() != nil {
		return
	}
	read := func(limit int64) (int, []byte, error) {
		conn.SetReadLimit(limit)
		kind, data, err := conn.ReadMessage()
		service.MonitorWSMessage(ctx, "client", true, len(data), err)
		var closed *websocket.CloseError
		if errors.As(err, &closed) && (closed.Code == websocket.CloseNormalClosure || closed.Code == websocket.CloseGoingAway) {
			service.MonitorWSShutdown(ctx, closed.Code)
		}
		return kind, data, err
	}
	for {
		kind, data, err := read(geminiws.MaxMetadataBytes)
		if err != nil {
			return
		}
		var request geminiws.Request
		if kind != websocket.TextMessage || common.Unmarshal(data, &request) != nil ||
			!validGeminiWSRequest(request) || !busy.CompareAndSwap(false, true) {
			closeInvalidGeminiWSRequest(ctx, conn)
			return
		}
		kind, body, err := read(bodyLimit)
		if err != nil {
			return
		}
		if kind != websocket.BinaryMessage || request.Method == http.MethodGet && len(body) != 0 {
			closeInvalidGeminiWSRequest(ctx, conn)
			return
		}
		if refreshDeadline() != nil {
			return
		}
		select {
		case calls <- geminiWSCall{request: request, body: body}:
		case <-ctx.Done():
			return
		}
	}
}

func validGeminiWSRequest(request geminiws.Request) bool {
	if !geminiws.Supports(request.Method, request.Path) {
		return false
	}
	query, err := url.ParseQuery(request.Query)
	return err == nil && !query.Has("key") &&
		httpguts.ValidHeaderFieldValue(request.Accept) && httpguts.ValidHeaderFieldValue(request.ContentType) &&
		httpguts.ValidHeaderFieldValue(request.ContentEncoding) && httpguts.ValidHeaderFieldValue(request.UserAgent)
}

func closeInvalidGeminiWSRequest(ctx context.Context, conn *websocket.Conn) {
	const code = websocket.ClosePolicyViolation
	service.MonitorWSShutdown(ctx, code)
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, "invalid Gemini request"), time.Now().Add(time.Second))
}

type geminiWSResponse struct {
	header http.Header
	status int
	send   func(int, []byte) error
	err    error
}

func (w *geminiWSResponse) Header() http.Header { return w.header }

func (w *geminiWSResponse) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	headers := w.header.Clone()
	for _, value := range headers.Values("Connection") {
		for name := range strings.SplitSeq(value, ",") {
			headers.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
		"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		headers.Del(name)
	}
	data, err := common.Marshal(geminiws.Response{Status: status, Header: headers})
	if err == nil && len(data) > geminiws.MaxMetadataBytes {
		err = errors.New("Gemini response headers exceed the WebSocket limit")
	}
	if err == nil {
		err = w.send(websocket.TextMessage, data)
	}
	w.err = err
}

func (w *geminiWSResponse) Flush() { w.WriteHeader(http.StatusOK) }

func (w *geminiWSResponse) FlushError() error {
	w.Flush()
	return w.err
}

func (w *geminiWSResponse) Write(data []byte) (int, error) {
	w.Flush()
	written := 0
	for w.err == nil && written < len(data) {
		end := min(written+geminiws.ResponseChunkBytes, len(data))
		w.err = w.send(websocket.BinaryMessage, data[written:end])
		if w.err == nil {
			written = end
		}
	}
	return written, w.err
}
