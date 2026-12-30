package devin

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"9router/proxy/internal/acp"
)

var DefaultManager = acp.NewManager(acp.ManagerOptions{})

var (
	ErrAuth   = errors.New("devin-cli authentication failed; run `devin auth login`")
	ErrQuota  = errors.New("devin-cli quota exhausted")
	ErrBinary = errors.New("devin binary not found; install via https://cli.devin.ai or set CLI_DEVIN_BIN")
	ErrStall  = errors.New("devin-cli agent returned only a status message and no answer")
	ErrPolicy = errors.New("devin-cli account disabled or policy violation")
)

func resolveBinary(override string) (string, error) {
	if override != "" {
		return override, nil
	}
	if v := os.Getenv("CLI_DEVIN_BIN"); v != "" {
		return v, nil
	}
	if runtime.GOOS == "windows" {
		if local := os.Getenv("LOCALAPPDATA"); local != "" {
			p := filepath.Join(local, "devin", "cli", "bin", "devin.exe")
			if _, err := os.Stat(p); err == nil {
				return p, nil
			}
		}
	}
	home, err := os.UserHomeDir()
	if err == nil {
		for _, p := range []string{
			filepath.Join(home, ".local", "share", "devin", "bin", "devin"),
			filepath.Join(home, ".devin", "bin", "devin"),
		} {
			if _, err := os.Stat(p); err == nil {
				return p, nil
			}
		}
	}
	return "devin", nil
}

type TurnOptions struct {
	Binary   string
	Home     string
	WorkDir  string
	ProxyURL string
	APIKey   string
}

type TurnEvent struct {
	Kind     acp.UpdateKind
	Text     string
	ToolCall *ToolCall
	Done     bool
	Err      error
}

type ToolCall struct {
	ID    string
	Name  string
	Input []byte
}

func RunTurn(ctx context.Context, opts TurnOptions, model string, prompt []acp.PromptBlock, onEvent func(TurnEvent)) error {
	return runTurn(ctx, opts, model, prompt, onEvent)
}
