package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/geminiws"
	"github.com/gorilla/websocket"
)

type geminiWSFrame struct {
	kind int
	data []byte
}

type geminiSocket struct {
	conn       *websocket.Conn
	credential [32]byte
	bodyLimit  int64
	frames     chan geminiWSFrame
	done       chan struct{}
	closeOnce  sync.Once
}

func (s *geminiSocket) close(code int) {
	s.closeOnce.Do(func() {
		close(s.done)
		if code != 0 {
			data := websocket.FormatCloseMessage(code, "")
			_ = s.conn.WriteControl(websocket.CloseMessage, data, time.Now().Add(time.Second))
		}
		_ = s.conn.Close()
	})
}

func (s *geminiSocket) readFrames() {
	defer close(s.frames)
	defer s.close(0)
	refreshDeadline := func() error {
		return s.conn.SetReadDeadline(time.Now().Add(geminiws.PingTimeout))
	}
	s.conn.SetPongHandler(func(string) error { return refreshDeadline() })
	if refreshDeadline() != nil {
		return
	}
	s.conn.SetReadLimit(geminiws.ResponseChunkBytes)
	for {
		kind, data, err := s.conn.ReadMessage()
		if err != nil {
			return
		}
		select {
		case s.frames <- geminiWSFrame{kind: kind, data: data}:
		case <-s.done:
			return
		}
	}
}

func (s *geminiSocket) keepAlive(ctx context.Context) {
	ticker := time.NewTicker(geminiws.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.close(websocket.CloseGoingAway)
			return
		case <-s.done:
			return
		case <-ticker.C:
			if s.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)) != nil {
				s.close(0)
				return
			}
		}
	}
}

func (p *proxy) dialGemini(r *http.Request, target url.URL, authorization string) (*geminiSocket, *http.Response, error) {
	credential := sha256.Sum256([]byte(authorization))
	p.geminiMu.Lock()
	idle := p.geminiIdle
	if idle != nil && idle.credential == credential {
		p.geminiIdle = nil
	} else {
		idle = nil
	}
	p.geminiMu.Unlock()
	if idle != nil {
		select {
		case <-idle.done:
		default:
			return idle, nil, nil
		}
	}

	dialer := p.dialer
	dialer.Subprotocols = []string{geminiws.Subprotocol}
	headers := make(http.Header)
	if authorization != "" {
		headers.Set("Authorization", authorization)
	}
	conn, response, err := dialer.DialContext(r.Context(), target.String(), headers)
	if err != nil {
		return nil, response, err
	}
	if conn.Subprotocol() != geminiws.Subprotocol {
		_ = conn.Close()
		return nil, response, errors.New("Gemini WebSocket subprotocol was not negotiated")
	}
	bodyLimit, _ := strconv.ParseInt(response.Header.Get(geminiws.MaxBodyHeader), 10, 64)
	if bodyLimit <= 0 {
		bodyLimit = geminiws.DefaultBodyBytes
	}
	socket := &geminiSocket{
		conn: conn, credential: credential, bodyLimit: bodyLimit,
		frames: make(chan geminiWSFrame, 1), done: make(chan struct{}),
	}
	ctx := p.cacheContext
	if ctx == nil {
		ctx = context.Background()
	}
	go socket.readFrames()
	go socket.keepAlive(ctx)
	p.logf("Gemini WS connected upstream_request_id=%q", response.Header.Get(common.RequestIdKey))
	return socket, response, nil
}

func (p *proxy) releaseGemini(socket *geminiSocket) {
	select {
	case <-socket.done:
		return
	default:
	}
	// 每条连接同一时刻只承载一次调用。并发请求可另建连接，空闲时最多保留一条。
	p.geminiMu.Lock()
	previous := p.geminiIdle
	p.geminiIdle = socket
	p.geminiMu.Unlock()
	if previous != nil {
		previous.close(websocket.CloseNormalClosure)
	}
}

func (p *proxy) forwardGeminiWebSocket(w http.ResponseWriter, r *http.Request, target url.URL, modelsPath, key string) {
	request := geminiws.Request{
		Method: r.Method, Path: modelsPath, Query: target.RawQuery,
		Accept: r.Header.Get("Accept"), ContentType: r.Header.Get("Content-Type"),
		ContentEncoding: r.Header.Get("Content-Encoding"), UserAgent: r.UserAgent(),
	}
	metadata, err := common.Marshal(request)
	if err != nil || len(metadata) > geminiws.MaxMetadataBytes {
		http.Error(w, "Gemini 请求元数据过大", http.StatusRequestHeaderFieldsTooLarge)
		return
	}
	target.Scheme = wsScheme(target.Scheme)
	target.Path = strings.TrimSuffix(target.Path, modelsPath) + geminiws.Path
	target.RawQuery, target.Fragment, target.User = "", "", nil
	authorization := r.Header.Get("Authorization")
	if key != "" {
		authorization = "Bearer " + key
	}

	socket, handshake, err := p.dialGemini(r, target, authorization)
	if handshake != nil && handshake.Body != nil {
		defer handshake.Body.Close()
	}
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if handshake != nil {
			p.logf("Gemini WS handshake status=%d", handshake.StatusCode)
			switch handshake.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests, http.StatusServiceUnavailable:
				for _, name := range []string{"Content-Type", "Retry-After", "WWW-Authenticate", common.RequestIdKey} {
					if value := handshake.Header.Get(name); value != "" {
						w.Header().Set(name, value)
					}
				}
				w.WriteHeader(handshake.StatusCode)
				_, _ = io.Copy(w, handshake.Body)
				return
			}
		}
		http.Error(w, "Gemini 上游 WebSocket 握手失败", http.StatusBadGateway)
		return
	}

	stopCancel := context.AfterFunc(r.Context(), func() { socket.close(websocket.CloseGoingAway) })
	reuse := false
	defer func() {
		if stopCancel() && reuse && r.Context().Err() == nil {
			p.releaseGemini(socket)
		} else {
			socket.close(websocket.CloseGoingAway)
		}
	}()
	if r.ContentLength > socket.bodyLimit {
		reuse = true
		http.Error(w, "Gemini 请求体过大", http.StatusRequestEntityTooLarge)
		return
	}
	if err := socket.conn.WriteMessage(websocket.TextMessage, metadata); err != nil {
		p.geminiWSError(w, r, false)
		return
	}
	body, err := socket.conn.NextWriter(websocket.BinaryMessage)
	if err != nil {
		p.geminiWSError(w, r, false)
		return
	}
	if r.Method == http.MethodPost && r.Body != nil {
		n, err := io.Copy(body, io.LimitReader(r.Body, socket.bodyLimit))
		if err != nil {
			p.geminiWSError(w, r, false)
			return
		}
		if n == socket.bodyLimit {
			var extra [1]byte
			if _, err := io.ReadFull(r.Body, extra[:]); err != io.EOF {
				if err == nil {
					http.Error(w, "Gemini 请求体过大", http.StatusRequestEntityTooLarge)
				} else {
					p.geminiWSError(w, r, false)
				}
				return
			}
		}
	}
	if err := body.Close(); err != nil {
		p.geminiWSError(w, r, false)
		return
	}

	var head geminiws.Response
	select {
	case <-r.Context().Done():
		return
	case frame, ok := <-socket.frames:
		if !ok || frame.kind != websocket.TextMessage || len(frame.data) > geminiws.MaxMetadataBytes ||
			common.Unmarshal(frame.data, &head) != nil || head.Status < 200 || head.Status > 599 {
			p.geminiWSError(w, r, false)
			return
		}
	}
	if head.Status >= 300 && head.Status < 400 && head.Header.Get("Location") != "" {
		http.Error(w, "Gemini 上游返回重定向", http.StatusBadGateway)
		return
	}
	copyHeaders(w.Header(), head.Header)
	mediaType, _, _ := mime.ParseMediaType(head.Header.Get("Content-Type"))
	streaming := mediaType == "text/event-stream"
	encoding := head.Header.Get("Content-Encoding")
	filterComments := streaming && (encoding == "" || strings.EqualFold(encoding, "identity"))
	if filterComments {
		w.Header().Del("Content-Length")
	}
	w.WriteHeader(head.Status)
	output := http.NewResponseController(w)
	if streaming && output.Flush() != nil {
		return
	}
	var sseFilter geminiSSEFilter
	for {
		select {
		case <-r.Context().Done():
			return
		case frame, ok := <-socket.frames:
			if ok && frame.kind == websocket.TextMessage && string(frame.data) == geminiws.End {
				reuse = head.Status != http.StatusUnauthorized && head.Status != http.StatusForbidden
				p.logf("Gemini WS response %d for %s %s", head.Status, r.Method, modelsPath)
				return
			}
			if !ok || frame.kind != websocket.BinaryMessage {
				p.geminiWSError(w, r, true)
				return
			}
			data := frame.data
			if filterComments {
				data = sseFilter.stripComments(data)
				if len(data) == 0 {
					continue
				}
			}
			if _, err := w.Write(data); err != nil {
				return
			}
			if streaming && output.Flush() != nil {
				return
			}
		}
	}
}

type geminiSSEFilter struct {
	bomBytes int
	inLine   bool
	comment  bool
	hasField bool
	afterCR  bool
}

// stripComments 原地过滤注释及空事件，跨帧保留行状态，正文无需等待完整事件。
func (f *geminiSSEFilter) stripComments(data []byte) []byte {
	const bom = "\xef\xbb\xbf"
	output := data[:0]
	for _, b := range data {
		if f.bomBytes < len(bom) {
			if b == bom[f.bomBytes] {
				f.bomBytes++
				output = append(output, b)
				continue
			}
			if f.bomBytes > 0 {
				f.inLine, f.hasField = true, true
			}
			f.bomBytes = len(bom)
		}
		if f.afterCR {
			f.afterCR = false
			if b == '\n' {
				continue
			}
		}
		if b == '\r' || b == '\n' {
			// 统一为 LF，避免去掉注释后相邻的 CR 和 LF 被合并成一个换行。
			if !f.comment && f.hasField {
				output = append(output, '\n')
			}
			if !f.inLine {
				f.hasField = false
			}
			f.inLine, f.comment = false, false
			f.afterCR = b == '\r'
			continue
		}
		if !f.inLine {
			f.inLine, f.comment = true, b == ':'
			f.hasField = f.hasField || !f.comment
		}
		if !f.comment {
			output = append(output, b)
		}
	}
	return output
}

func (p *proxy) geminiWSError(w http.ResponseWriter, r *http.Request, started bool) {
	if r.Context().Err() != nil {
		return
	}
	p.logf("Gemini WS transport failed for %s %s", r.Method, r.URL.Path)
	if started {
		// 已发送响应头时让 HTTP 客户端看到流中断，避免把异常断开变成正常 EOF。
		panic(http.ErrAbortHandler)
	}
	http.Error(w, "Gemini 上游 WebSocket 响应中断", http.StatusBadGateway)
}
