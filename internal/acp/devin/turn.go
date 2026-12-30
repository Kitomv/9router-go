package devin

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"9router/proxy/internal/acp"
)

// runTurn drives one devin-cli turn over ACP JSON-RPC on stdio.
//
// Protocol (matches upstream decolua/9router open-sse/executors/devin-cli.js):
//   1. spawn `devin acp --agent-type summarizer` (summarizer = no FS tools,
//      pure text replies, safe for proxy use)
//   2. send initialize → session/new (model + cwd) → session/prompt
//   3. receive session/update notifications (streaming text deltas)
//   4. kill subprocess on [DONE] or error
//
// Credentials: WINDSURF_API_KEY env passed to devin when opts.APIKey is set;
// otherwise devin falls back to credentials stored by `devin auth login`.
func runTurn(ctx context.Context, opts TurnOptions, model string, prompt []acp.PromptBlock, onEvent func(TurnEvent)) error {
	bin, err := resolveBinary(opts.Binary)
	if err != nil {
		return err
	}
	env := os.Environ()
	if opts.APIKey != "" {
		env = append(env, "WINDSURF_API_KEY="+opts.APIKey)
	}
	cmd := exec.CommandContext(ctx, bin, "acp", "--agent-type", "summarizer")
	cmd.Env = env
	if home := opts.Home; home != "" {
		if err := os.MkdirAll(home, 0o700); err != nil {
			return fmt.Errorf("create devin home: %w", err)
		}
		cmd.Dir = home
	}
	client, err := acp.Start(ctx, cmd)
	if err != nil {
		return fmt.Errorf("devin-cli: acp start: %w", err)
	}
	defer client.Close()

	if _, err := client.Call(ctx, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientInfo":         map[string]any{"name": "9router", "version": "1.0"},
		"clientCapabilities": map[string]any{},
	}); err != nil {
		return classifyError(err)
	}

	sid, err := newSession(ctx, client, opts.WorkDir)
	if err != nil {
		return err
	}

	finished := false

	if err := streamPrompt(ctx, client, sid, model, prompt, onEvent); err != nil {
		if !finished {
			finished = true
			_ = onEvent(TurnEvent{Kind: acp.UpdateError, Text: err.Error(), Err: err})
		}
		return err
	}
	finished = true
	_ = onEvent(TurnEvent{Kind: acp.UpdateDone, Done: true})
	return nil
}

// newSession creates an ACP session and returns its id.
func newSession(ctx context.Context, client *acp.Client, workDir string) (string, error) {
	params := map[string]any{}
	if workDir != "" {
		params["cwd"] = workDir
	} else if d, err := os.UserHomeDir(); err == nil {
		params["cwd"] = filepath.Join(d, ".9router", "devin-cli")
	}
	res, err := client.Call(ctx, "session/new", params)
	if err != nil {
		return "", classifyError(err)
	}
	var session struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(res, &session); err != nil || session.SessionID == "" {
		return "", fmt.Errorf("devin-cli: session/new returned no sessionId")
	}
	return session.SessionID, nil
}

// streamPrompt sends session/prompt and pumps session/update notifications
// into onEvent until the turn ends.
func streamPrompt(ctx context.Context, client *acp.Client, sid, model string, prompt []acp.PromptBlock, onEvent func(TurnEvent)) error {
	var textBuilder strings.Builder
	for _, b := range prompt {
		if b.Type == "" || b.Type == "text" {
			textBuilder.WriteString(b.Text)
			textBuilder.WriteString("\n")
		}
	}
	promptText := strings.TrimSpace(textBuilder.String())

	if _, err := client.Call(ctx, "session/prompt", map[string]any{
		"sessionId": sid,
		"model":     model,
		"prompt":    promptText,
	}); err != nil {
		return classifyError(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for note := range client.Notifications() {
			if note.Method != "session/update" && note.Method != "$/update" {
				continue
			}
			kind, txt, _, err := acp.ParseUpdate(note.Params)
			if err != nil {
				continue
			}
			switch kind {
			case acp.UpdateText:
				_ = onEvent(TurnEvent{Kind: acp.UpdateText, Text: txt})
			case acp.UpdateThinking:
				_ = onEvent(TurnEvent{Kind: acp.UpdateThinking, Text: txt})
			case acp.UpdateDone:
				_ = onEvent(TurnEvent{Kind: acp.UpdateDone, Done: true})
				return
			case acp.UpdateError:
				_ = onEvent(TurnEvent{Kind: acp.UpdateError, Text: txt})
				return
			}
		}
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "free usage limit"):
		return fmt.Errorf("%w: %w", ErrQuota, err)
	case strings.Contains(msg, "invalid_grant"), strings.Contains(msg, "unauthorized"),
		strings.Contains(msg, "401"), strings.Contains(msg, "login"),
		strings.Contains(msg, "sign-in"), strings.Contains(msg, "sign in"),
		strings.Contains(msg, "authentication"):
		return fmt.Errorf("%w: %w", ErrAuth, err)
	case strings.Contains(msg, "quota"), strings.Contains(msg, "429"),
		strings.Contains(msg, "rate_limit"), strings.Contains(msg, "rate limit"),
		strings.Contains(msg, "free usage limit reached"):
		return fmt.Errorf("%w: %w", ErrQuota, err)
	case strings.Contains(msg, "403"), strings.Contains(msg, "policy"), strings.Contains(msg, "disabled"),
		strings.Contains(msg, "tos"), strings.Contains(msg, "violation of terms of service"):
		return fmt.Errorf("%w: %w", ErrPolicy, err)
	default:
		return err
	}
}
