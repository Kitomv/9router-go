package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"9router/proxy/internal/acp"
	"9router/proxy/internal/acp/devin"
	"9router/proxy/internal/proxy"
	"9router/proxy/internal/translator"
)

// ForwardDevinACP serves OpenAI Chat Completions through the official Devin
// CLI over the Agent Client Protocol (ACP JSON-RPC on stdio). It is
// intentionally a separate provider from opencode-acp and agy-acp: no
// cross-provider aliasing, no shared HTTP transport. Credentials come from
// `devin auth login` (stored locally); no API key is required on the
// connection.
func ForwardDevinACP(w http.ResponseWriter, req *Request) error {
	ctx := req.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	var chat acp.ChatRequest
	if err := json.Unmarshal(req.Body, &chat); err != nil {
		return &proxy.UpstreamError{StatusCode: http.StatusBadRequest, Body: jsonError("devin-acp: invalid request body: " + err.Error())}
	}
	model := chat.Model
	if model == "" {
		model = req.ModelName
	}
	prompt := acp.BuildPrompt(&chat, acp.DefaultPreamble)
	opts := devin.TurnOptions{
		Home:     devinHome(req),
		WorkDir:  devinWorkDir(req),
		ProxyURL: req.ProxyURL,
		APIKey:   req.APIKey,
	}
	if v, ok := req.ConnData["devinPath"].(string); ok && v != "" {
		opts.Binary = v
	}
	release, err := devin.DefaultManager.Acquire(ctx, "devin-acp")
	if err != nil {
		return &proxy.UpstreamError{StatusCode: http.StatusServiceUnavailable, Body: jsonError("devin-acp: " + err.Error())}
	}
	defer release()
	responseID := fmt.Sprintf("chatcmpl-dacp-%d", time.Now().UnixMilli())
	created := time.Now().Unix()
	var text string
	var thinking string
	var toolCalls []map[string]any
	onEvent := func(ev devin.TurnEvent) {
		switch ev.Kind {
		case acp.UpdateText:
			text += ev.Text
		case acp.UpdateThinking:
			thinking += ev.Text
		case acp.UpdateToolCall:
			if ev.ToolCall != nil {
				toolCalls = append(toolCalls, map[string]any{
					"id":   ev.ToolCall.ID,
					"type": "function",
					"function": map[string]any{
						"name":      ev.ToolCall.Name,
						"arguments": string(ev.ToolCall.Input),
					},
				})
			}
		}
		if req.ResponseBuf != nil && ev.Text != "" {
			_, _ = req.ResponseBuf.Write([]byte(ev.Text))
		}
	}
	if req.IsStream {
		return runDevinACPStream(ctx, w, req, opts, model, prompt, responseID, created)
	}
	if err := devin.RunTurn(ctx, opts, model, prompt, onEvent); err != nil {
		return devinACPError(err)
	}
	message := map[string]any{"role": "assistant", "content": text}
	if thinking != "" {
		message["reasoning_content"] = thinking
	}
	finish := "stop"
	if len(toolCalls) > 0 {
		message["tool_calls"] = toolCalls
		finish = "tool_calls"
	}
	out := map[string]any{
		"id": responseID, "object": "chat.completion", "created": created, "model": model,
		"choices": []map[string]any{{"index": 0, "message": message, "finish_reason": finish}},
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return jsonResponse(req.Ctx, w, bytes.NewReader(b), req.TranslateResp, nil)
}

func runDevinACPStream(
	ctx context.Context,
	w http.ResponseWriter,
	req *Request,
	opts devin.TurnOptions,
	model string,
	prompt []acp.PromptBlock,
	responseID string,
	created int64,
) error {
	s := &devinACPStream{
		req:        req,
		opts:       opts,
		model:      model,
		prompt:     prompt,
		responseID: responseID,
		created:    created,
		hw:         proxy.NewHeartbeatWriter(ctx, w, 0),
		sessionKey: translator.NewSessionKey("devin-acp-stream"),
		claude:     req.TranslateResp,
	}
	if translator.NeedsResponsesBridge(ctx) {
		s.bridge = NewResponsesBridge(
			translator.RequestedModelFromContext(ctx),
			translator.CustomToolNamesFrom(ctx),
			func(frame []byte) error {
				s.open()
				if req.ResponseBuf != nil {
					_, _ = req.ResponseBuf.Write(frame)
				}
				if _, err := s.hw.Write(frame); err != nil {
					return err
				}
				if s.flusher != nil {
					s.flusher.Flush()
				}
				return nil
			},
		)
	}
	if err := s.emitOpenAI(map[string]any{
		"id":      responseID,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
		"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil}},
	}); err != nil {
		return err
	}
	if err := devin.RunTurn(ctx, opts, model, prompt, s.onEvent); err != nil {
		return devinACPError(err)
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return s.hw.Close()
}

type devinACPStream struct {
	req        *Request
	opts       devin.TurnOptions
	model      string
	prompt     []acp.PromptBlock
	responseID string
	created    int64
	hw      *proxy.HeartbeatWriter
	flusher http.Flusher
	opened  bool
	sessionKey string
	claude     bool
	bridge *ResponsesBridge
}

func (s *devinACPStream) onEvent(ev devin.TurnEvent) {
	switch ev.Kind {
	case acp.UpdateText:
		s.emitText(ev.Text)
	case acp.UpdateThinking:
		s.emitThinking(ev.Text)
	case acp.UpdateDone:
		s.finish()
	case acp.UpdateError:
		s.fail(ev.Err)
	}
	if s.req != nil && s.req.ResponseBuf != nil && ev.Text != "" {
		_, _ = s.req.ResponseBuf.Write([]byte(ev.Text))
	}
}

func (s *devinACPStream) emitText(text string) {
	if text == "" {
		return
	}
	s.open()
	if err := s.emitOpenAI(map[string]any{
		"id":      s.responseID,
		"object":  "chat.completion.chunk",
		"created": s.created,
		"model":   s.model,
		"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": text}, "finish_reason": nil}},
	}); err != nil {
		s.fail(err)
	}
}

func (s *devinACPStream) emitThinking(text string) {
	if text == "" {
		return
	}
	s.open()
	if err := s.emitOpenAI(map[string]any{
		"id":      s.responseID,
		"object":  "chat.completion.chunk",
		"created": s.created,
		"model":   s.model,
		"choices": []map[string]any{{"index": 0, "delta": map[string]any{"reasoning_content": text}, "finish_reason": nil}},
	}); err != nil {
		s.fail(err)
	}
}

func (s *devinACPStream) emitOpenAI(chunk map[string]any) error {
	b, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	if s.bridge != nil {
		return s.bridge.Feed(b)
	}
	return s.hw.Write(append(append([]byte("data: "), b...), "\n\n"...))
}

func (s *devinACPStream) open() {
	if s.opened {
		return
	}
	s.opened = true
	s.hw.Header().Set("Content-Type", "text/event-stream")
	s.hw.Header().Set("Cache-Control", "no-cache")
	s.hw.Header().Set("Connection", "keep-alive")
	if s.claude {
		s.hw.Header().Set("anthropic-version", "2023-06-01")
		s.hw.Header().Set("anthropic-beta", "messages-2025-01-14")
	}
}

func (s *devinACPStream) finish() {
	if s.claude {
		if end := translator.EnsureStreamClosed(s.sessionKey); len(end) > 0 {
			_, _ = s.hw.Write(end)
		}
		translator.ClearStreamState(s.sessionKey)
	} else {
		_, _ = s.hw.Write([]byte("data: [DONE]\n\n"))
	}
	_ = s.hw.Close()
}

func (s *devinACPStream) fail(err error) {
	_ = s.hw.Write(proxy.BuildStreamErrorBytes(http.StatusBadGateway, "devin-acp: "+err.Error(), proxy.SSEFormatOpenAI))
	_ = s.hw.Close()
}

func devinACPError(err error) error {
	if err == nil {
		return nil
	}
	status := http.StatusBadGateway
	switch {
	case errors.Is(err, devin.ErrAuth):
		status = http.StatusUnauthorized
	case errors.Is(err, devin.ErrQuota):
		status = http.StatusTooManyRequests
	case errors.Is(err, devin.ErrPolicy):
		status = http.StatusForbidden
	case errors.Is(err, devin.ErrBinary):
		status = http.StatusServiceUnavailable
	}
	return &proxy.UpstreamError{StatusCode: status, Body: jsonError("devin-acp: " + err.Error())}
}

func devinHome(req *Request) string {
	if v, ok := req.ConnData["devinHome"].(string); ok && v != "" {
		return v
	}
	return ""
}

func devinWorkDir(req *Request) string {
	if v, ok := req.ConnData["devinWorkDir"].(string); ok && v != "" {
		return v
	}
	return devinHome(req)
}
