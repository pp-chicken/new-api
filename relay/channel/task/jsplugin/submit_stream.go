package jsplugin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	pluginruntime "github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/gin-gonic/gin"
)

// submitEventStream is how one SSE submission is read: client, when set, is
// the client of a native route, which receives every upstream event as it
// arrives, and frameLimit bounds each event.
type submitEventStream struct {
	client     *gin.Context
	frameLimit int64
}

// readSubmitEvents owns only SSE framing and bounded JSON state. The plugin
// interprets data, accumulates provider output and decides when it is
// complete. On a native route each event also reaches the client as the
// vendor sent it, before the plugin reads it. Once one has, the client holds
// vendor output and the submission settles instead of failing. The upstream
// finished the stream when the plugin reports completion or the upstream
// closes it, and the last result settles as usual. A stream that stops any
// other way (a read error, the idle timeout or the submission deadline, a
// failed hook, invalid state or changes, a size limit) is reported stopped:
// the plugin did not see the end of the vendor's work, so its usage cannot
// lower the reserved charge, and the client's stream is cut off rather than
// closed. A result that invalid changes left half applied is never published.
func (a *TaskAdaptor) readSubmitEvents(parent context.Context, resp *http.Response, driverContext map[string]any, stream submitEventStream) (_ any, stopped bool, readErr error) {
	started := time.Now()
	stage, media := "content_type", "other"
	lines, events, bytesRead := 0, 0, 0
	lastEvent := "none"
	dataLines, eventLines, blankLines, commentLines, unknownLines, indentedLines := 0, 0, 0, 0, 0, 0
	pendingDataLines := 0
	firstContent := "none"
	// 此兼容仅用于内置图片协议，不放宽其他任务插件的 SSE 合约。
	allowImageJSON := a.plugin.Meta.Key == "openai-image" && a.plugin.Meta.SubmitMode == "background"
	var imageJSON strings.Builder
	jsonStarted := false
	// 只记录阶段、计数及固定分类，不记录原始错误、事件数据、请求体或响应头。
	defer func() {
		if a.plugin.Meta.SubmitMode != "background" {
			return
		}
		reason := "none"
		if readErr != nil {
			reason = "stage_failed"
			switch {
			case errors.Is(readErr, context.DeadlineExceeded):
				reason = "deadline_exceeded"
			case errors.Is(readErr, context.Canceled):
				reason = "context_canceled"
			case readErr.Error() == "task submit stream idle timeout":
				reason = "idle_timeout"
			}
			if stage == "plugin_hook" {
				// 仅将本插件的固定校验文案映射为代码，绝不输出未知异常内容。
				for _, item := range []struct{ text, code string }{
					{"图片流事件不是有效 JSON", "invalid_json"},
					{"图片流事件必须是对象", "invalid_event_shape"},
					{"上游生图失败", "upstream_error_event"},
					{"完成事件缺少图片内容", "missing_image_payload"},
					{"不支持的图片格式", "unsupported_image_format"},
					{"图片流未返回全部完整图片", "incomplete_images"},
					{"图片数量超过请求数量", "excess_images"},
				} {
					if strings.Contains(readErr.Error(), item.text) {
						reason = item.code
						break
					}
				}
			}
		}
		// 分帧失败时也保留结构证据；所有值都是计数或固定类别，不保存原始行。
		framing := fmt.Sprintf("data_lines=%d event_lines=%d blank_lines=%d comment_lines=%d unknown_lines=%d indented_lines=%d pending_data_lines=%d first_content=%s",
			dataLines, eventLines, blankLines, commentLines, unknownLines, indentedLines, pendingDataLines, firstContent)
		if readErr != nil && events == 0 && media == "text/event-stream" && a.diagnostics != nil {
			a.diagnostics.ResponseKind = "sse_framing_summary"
			a.diagnostics.ResponseBody = framing
		}
		message := fmt.Sprintf("background_image_stream task=%s plugin=%s status=%d media=%s stage=%s reason=%s lines=%d events=%d bytes=%d last_event=%s elapsed_ms=%d",
			driverContext["publicTaskId"], a.plugin.Meta.Key, resp.StatusCode, media, stage, reason, lines, events, bytesRead, lastEvent, time.Since(started).Milliseconds())
		message += " " + framing
		if readErr != nil {
			logger.LogWarn(parent, message)
		} else {
			logger.LogInfo(parent, message)
		}
	}()
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch mediaType {
	case "text/event-stream", "application/json", "text/html", "text/plain":
		media = mediaType
	}
	if err != nil || (mediaType != "text/event-stream" && !(allowImageJSON && mediaType == "application/json")) {
		if a.diagnostics != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10+1))
			a.diagnostics.ResponseKind = "body"
			a.diagnostics.ResponseBody = a.diagnosticBody(string(body))
			a.captureTaskFailure(string(body))
		}
		return nil, false, fmt.Errorf("expected a text/event-stream submit response")
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	stopClose := context.AfterFunc(ctx, func() { _ = resp.Body.Close() })
	defer stopClose()
	idleTimeout := time.Duration(constant.StreamingTimeout) * time.Second
	if idleTimeout <= 0 {
		idleTimeout = 30 * time.Second
	}
	timer := time.AfterFunc(idleTimeout, func() { cancel(fmt.Errorf("task submit stream idle timeout")) })
	defer timer.Stop()

	scanner := helper.NewStreamScanner(resp.Body, int(stream.frameLimit)+1)
	hook := "parseSubmitEvent"
	var accumulated *pluginruntime.JSONState
	if pluginruntime.UsesSubmitEventDelta(a.plugin.Meta, a.plugin.Engine) {
		hook = "parseSubmitEventDelta"
		accumulated = pluginruntime.NewJSONState(a.resultLimit())
	}
	var state any
	var data []string
	var eventName, lastID string
	var frame strings.Builder
	relayed, completed := false, false
	frameBytes := 0
	firstLine := true
	stage = "read"
	for scanner.Scan() {
		if readErr = context.Cause(ctx); readErr != nil {
			break
		}
		timer.Reset(idleTimeout)
		line := scanner.Text()
		lines++
		bytesRead += len(line) + 1
		if firstLine {
			line = strings.TrimPrefix(line, "\ufeff")
			firstLine = false
		}
		// 部分兼容上游先输出心跳注释，随后在 SSE 响应中返回完整 JSON。
		// 仅在尚未出现任何 SSE 字段时识别；开始后不再跳过任何正文行。
		if allowImageJSON && !jsonStarted && firstContent == "none" && dataLines == 0 && eventLines == 0 && lastID == "" && strings.HasPrefix(strings.TrimSpace(line), "{") {
			jsonStarted = true
		}
		if jsonStarted {
			if imageJSON.Len()+len(line)+1 > a.resultLimit() {
				stage = "json_size"
				return nil, false, fmt.Errorf("task submit JSON response exceeds size limit")
			}
			imageJSON.WriteString(line)
			imageJSON.WriteByte('\n')
		}
		if line == "" {
			blankLines++
		} else {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
				indentedLines++
			}
			if firstContent == "none" && trimmed != "" && !strings.HasPrefix(line, ":") {
				switch {
				case strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "["):
					firstContent = "json_like"
				case strings.HasPrefix(trimmed, "data:") || strings.HasPrefix(trimmed, "event:") || strings.HasPrefix(trimmed, "id:") || strings.HasPrefix(trimmed, "retry:"):
					firstContent = "sse_field"
				default:
					firstContent = "other"
				}
			}
		}
		frameBytes += len(line) + 1
		if int64(frameBytes) > stream.frameLimit {
			stage = "event_size"
			readErr = fmt.Errorf("task submit SSE event exceeds size limit")
			break
		}
		if stream.client != nil {
			frame.WriteString(line)
			frame.WriteByte('\n')
		}
		if jsonStarted {
			if line != "" {
				unknownLines++
			}
			continue
		}
		if line != "" {
			field, value, _ := strings.Cut(line, ":")
			value, _ = strings.CutPrefix(value, " ")
			switch field {
			case "data":
				dataLines++
				data = append(data, value)
				pendingDataLines = len(data)
			case "event":
				eventLines++
				eventName = value
			case "id":
				if !strings.ContainsRune(value, '\x00') {
					lastID = value
				}
			case "retry":
				// 服务端重连提示不影响单次任务响应。
			default:
				if strings.HasPrefix(line, ":") {
					commentLines++
				} else {
					unknownLines++
				}
			}
			continue
		}
		frameBytes = 0
		if stream.client != nil {
			relaySubmitEvent(stream.client, frame.String())
			frame.Reset()
			relayed = true
		}
		if len(data) == 0 {
			eventName = ""
			continue
		}
		if eventName == "" {
			eventName = "message"
		}
		event := map[string]any{"event": eventName, "id": lastID, "data": strings.Join(data, "\n")}
		if a.diagnostics != nil {
			a.diagnostics.ResponseKind = "last_sse_event"
			a.diagnostics.ResponseBody = a.diagnosticBody(event["data"].(string))
			a.captureTaskFailure(event["data"].(string))
		}
		events++
		pendingDataLines = 0
		lastEvent = "other"
		switch eventName {
		case "message", "image_generation.completed", "image_generation.partial_image", "image_edit.completed", "image_edit.partial_image", "error":
			lastEvent = eventName
		}
		stage = "plugin_hook"
		value, err := a.plugin.Engine.Call(ctx, hook, driverContext, event, state)
		if err != nil {
			readErr = err
			break
		}
		stage = "hook_result"
		result, ok := value.(map[string]any)
		if !ok {
			readErr = fmt.Errorf("%s must return an object", hook)
			break
		}
		nextState, hasState := result["state"]
		done, hasDone := result["done"].(bool)
		if !hasState || !hasDone {
			readErr = fmt.Errorf("%s must return state and a boolean done", hook)
			break
		}
		encoded, err := common.Marshal(nextState)
		if err != nil {
			readErr = fmt.Errorf("invalid submit stream state: %w", err)
			break
		}
		if len(encoded) > maxTaskPluginPersistedJSONBytes {
			readErr = fmt.Errorf("task submit stream state exceeds size limit")
			break
		}
		if accumulated != nil {
			stage = "accumulation"
			if len(result) != 3 {
				readErr = fmt.Errorf("parseSubmitEventDelta must return only changes, state and done")
				break
			}
			// Control state is separate from the full result and is the only
			// snapshot passed back to JS on the next event.
			if len(encoded) > 64<<10 {
				readErr = fmt.Errorf("task submit stream control state exceeds size limit")
				break
			}
			if err = accumulated.Apply(ctx, result["changes"]); err != nil {
				readErr = fmt.Errorf("invalid submit stream changes: %w", err)
				accumulated, state = nil, nil
				break
			}
		}
		// Keep the exact encoded-byte limit above. Plain JSON state goes back
		// to the next event as is; codec-specific values (for example exported
		// typed arrays) retain the old normalization.
		if isPlainJSONValue(nextState, 0) {
			state = nextState
		} else {
			var decoded any
			if err = common.Unmarshal(encoded, &decoded); err != nil {
				readErr = err
				break
			}
			state = decoded
		}
		if done {
			stage = "complete"
			completed = true
			break
		}
		data = nil
		eventName = ""
		stage = "read"
	}
	if !completed && readErr == nil {
		readErr = context.Cause(ctx)
	}
	if !completed && readErr == nil && scanner.Err() != nil {
		readErr = fmt.Errorf("read task submit stream: %w", scanner.Err())
	}
	if readErr == nil && jsonStarted {
		stage = "json_fallback"
		var body map[string]any
		if err := common.UnmarshalJsonStr(imageJSON.String(), &body); err != nil {
			return nil, false, fmt.Errorf("invalid image JSON fallback response")
		}
		if a.diagnostics != nil {
			a.diagnostics.ResponseKind = "body"
			a.diagnostics.ResponseBody = a.diagnosticBody(imageJSON.String())
			a.captureTaskFailure(imageJSON.String())
		}
		// 图片数量和内容由 parseSubmitResponse 校验，读取成功不等于任务成功。
		return body, false, nil
	}
	result := state
	if accumulated != nil {
		var valueErr error
		if result, valueErr = accumulated.Value(); valueErr != nil && readErr == nil {
			readErr = valueErr
		}
	}
	switch {
	case readErr == nil && completed:
		return result, false, nil
	case !relayed:
		if readErr == nil {
			stage = "eof_before_completion"
			readErr = fmt.Errorf("task submit stream ended before the plugin reported completion")
		}
		return nil, false, readErr
	case readErr == nil:
		logger.LogDebug(stream.client, "task_plugin subsystem=adaptor event=relayed_stream_closed plugin=%q reason=eof_before_done", a.plugin.Meta.Key)
		return result, false, nil
	default:
		logger.LogWarn(stream.client, common.LogText("task plugin %s settles a relayed submit stream that stopped early at the reserved quota: %s", a.plugin.Meta.Key, readErr.Error()))
		// The client's stream is cut off rather than closed, so a downstream
		// gateway relaying it keeps its reservation too.
		_ = http.NewResponseController(stream.client.Writer).SetWriteDeadline(time.Now())
		return result, true, nil
	}
}

// relaySubmitEvent writes one upstream SSE event, as the vendor framed it, to
// the client of a native route. The first event commits a 200 event-stream
// response; a client that has left only misses the rest.
func relaySubmitEvent(c *gin.Context, frame string) {
	helper.SetEventStreamHeaders(c)
	_, _ = c.Writer.WriteString(frame)
	c.Writer.Flush()
}
