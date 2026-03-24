package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/creack/pty"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// Version is set at build time via -ldflags.
var Version = "dev"

// Marker for end of synchronous commands
const cmdMarker = "RUNTOOL_DONE_MARKER"

// ---------------------------------------------------------------------
// Tool request structs
// ---------------------------------------------------------------------

type RunInput struct {
	Command   string `json:"command"`
	SessionID string `json:"sessionId"`
}

type RunScreenInput struct {
	Command   string `json:"command"`
	SessionID string `json:"sessionId"`
	RawOutput bool   `json:"rawOutput,omitempty"`
}

// ---------------------------------------------------------------------
// Utility functions
// ---------------------------------------------------------------------

// filterOutCommandLines removes the echoed command from PTY output.
func filterOutCommandLines(output, cmd string) string {
	cmdTrim := strings.TrimSpace(cmd)
	lines := strings.Split(output, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == cmdTrim {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// processControlSequences converts caret notation (^C, ^D, etc.) to control bytes.
func processControlSequences(input string) string {
	replacements := map[string]string{
		"^X": "\x18", "^O": "\x0F", "^J": "\x0A", "^C": "\x03",
		"^D": "\x04", "^Z": "\x1A", "^[": "\x1B", "^H": "\x08",
		"^M": "\x0D", "^L": "\x0C", "^G": "\x07", "^U": "\x15",
		"^W": "\x17", "^Y": "\x19", "^V": "\x16", "^K": "\x0B",
		"^E": "\x05", "^A": "\x01", "^I": "\x09",
	}
	result := input
	for notation, ctrl := range replacements {
		result = strings.ReplaceAll(result, notation, ctrl)
	}
	return result
}

// filterAnsiSequences removes ANSI escape sequences from output.
func filterAnsiSequences(input string) string {
	ansiRegex := regexp.MustCompile(`\x1B\[[0-9;]*[a-zA-Z]`)
	return ansiRegex.ReplaceAllString(input, "")
}

// normalizeNewlines converts \r\n and \r to \n.
func normalizeNewlines(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	return s
}

// ---------------------------------------------------------------------
// Session — background reading from PTY
// ---------------------------------------------------------------------

type Session struct {
	ptmx    *os.File
	cmd     *exec.Cmd
	mu      sync.Mutex
	cond    *sync.Cond
	buf     bytes.Buffer
	closed  bool
	lastUse time.Time
	debug   bool
	logger  *log.Logger
}

func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	var errs []error
	if s.ptmx != nil {
		if err := s.ptmx.Close(); err != nil {
			errs = append(errs, fmt.Errorf("ptmx close error: %w", err))
		}
	}
	if s.cmd != nil && s.cmd.Process != nil {
		if err := s.cmd.Process.Kill(); err != nil {
			errs = append(errs, fmt.Errorf("process kill error: %w", err))
		}
		_ = s.cmd.Wait()
	}

	s.cond.Broadcast()

	if len(errs) > 0 {
		return fmt.Errorf("session close errors: %v", errs)
	}
	return nil
}

func (s *Session) logDebug(format string, args ...interface{}) {
	if s.debug {
		s.logger.Printf(format, args...)
	}
}

// readerLoop continuously reads from the PTY, appending to s.buf.
func (s *Session) readerLoop() {
	bufTmp := make([]byte, 4096)
	for {
		n, err := s.ptmx.Read(bufTmp)
		s.mu.Lock()
		if err != nil {
			s.logDebug("Read error: %v", err)
			s.mu.Unlock()
			return
		}
		if n > 0 {
			s.logDebug("Read %d bytes: %q", n, bufTmp[:n])
			s.buf.Write(bufTmp[:n])
			s.cond.Broadcast()
		}
		s.mu.Unlock()
	}
}

// readUntilMarkerInBuffer waits for cmdMarker in s.buf, or closed, or ctx done.
func (s *Session) readUntilMarkerInBuffer(ctx context.Context, startOffset int) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	markerBytes := []byte(cmdMarker)

	for {
		if s.closed {
			if len(s.buf.Bytes()) > startOffset {
				return string(s.buf.Bytes()[startOffset:]), io.EOF
			}
			return "", io.EOF
		}

		data := s.buf.Bytes()
		if len(data) > startOffset {
			idx := bytes.Index(data[startOffset:], markerBytes)
			if idx >= 0 {
				pos := startOffset + idx
				return string(data[startOffset:pos]), nil
			}
		}

		select {
		case <-ctx.Done():
			partial := ""
			if len(s.buf.Bytes()) > startOffset {
				partial = string(s.buf.Bytes()[startOffset:])
			}
			return partial, ctx.Err()
		default:
		}

		s.cond.Wait()
	}
}

// ---------------------------------------------------------------------
// SessionManager
// ---------------------------------------------------------------------

type SessionManager struct {
	mu       sync.RWMutex
	sessions map[string]*Session
	stopChan chan struct{}
	logger   *log.Logger
}

func NewSessionManager(logger *log.Logger) *SessionManager {
	sm := &SessionManager{
		sessions: make(map[string]*Session),
		stopChan: make(chan struct{}),
		logger:   logger,
	}
	go sm.cleanupLoop()
	return sm
}

func (sm *SessionManager) cleanupLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-sm.stopChan:
			return
		case <-ticker.C:
			sm.cleanup()
		}
	}
}

func (sm *SessionManager) cleanup() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	now := time.Now()
	for id, s := range sm.sessions {
		if now.Sub(s.lastUse) > 30*time.Minute {
			_ = s.Close()
			delete(sm.sessions, id)
		}
	}
}

func (sm *SessionManager) Close() error {
	close(sm.stopChan)

	sm.mu.Lock()
	defer sm.mu.Unlock()

	var errs []error
	for id, s := range sm.sessions {
		if err := s.Close(); err != nil {
			errs = append(errs, fmt.Errorf("session %s close error: %w", id, err))
		}
		delete(sm.sessions, id)
	}
	if len(errs) > 0 {
		return fmt.Errorf("session manager close errors: %v", errs)
	}
	return nil
}

func (sm *SessionManager) GetOrCreate(id string) (*Session, error) {
	sm.mu.RLock()
	existing, ok := sm.sessions[id]
	sm.mu.RUnlock()
	if ok {
		existing.lastUse = time.Now()
		return existing, nil
	}

	cmd := exec.Command("bash", "--noprofile", "--norc", "-i")
	cmd.Env = []string{
		"PATH=/usr/bin:/bin:/usr/sbin:/sbin:/usr/local/bin:/opt/homebrew/bin:/usr/local/go/bin",
		"TERM=xterm-256color",
		"LANG=en_US.UTF-8",
	}

	ptmx, err := pty.Start(cmd)
	if err != nil {
		return nil, fmt.Errorf("pty.Start error: %w", err)
	}

	setupCommands := []string{
		"unset PROMPT_COMMAND",
		"PS1=''",
		"stty -echo",
		"stty rows 24 cols 80",
		"stty -isig",
		"stty -icanon",
		"export TERM=xterm-256color",
	}
	setupScript := strings.Join(setupCommands, "; ") + "\n"
	_, _ = ptmx.Write([]byte(setupScript))

	sess := &Session{
		ptmx:    ptmx,
		cmd:     cmd,
		lastUse: time.Now(),
		debug:   false,
		logger:  sm.logger,
	}
	sess.cond = sync.NewCond(&sess.mu)
	go sess.readerLoop()

	time.Sleep(100 * time.Millisecond)

	sm.mu.Lock()
	sm.sessions[id] = sess
	sm.mu.Unlock()

	return sess, nil
}

// ---------------------------------------------------------------------
// Tool handlers (typed for mark3labs/mcp-go)
// ---------------------------------------------------------------------

func (sm *SessionManager) handleRun(ctx context.Context, request mcp.CallToolRequest, input RunInput) (*mcp.CallToolResult, error) {
	sess, err := sm.GetOrCreate(input.SessionID)
	if err != nil {
		return nil, err
	}
	sess.lastUse = time.Now()

	sess.mu.Lock()
	startOffset := len(sess.buf.Bytes())
	sess.mu.Unlock()

	cmdLine := fmt.Sprintf("%s\necho %s\n", input.Command, cmdMarker)
	if _, werr := sess.ptmx.Write([]byte(cmdLine)); werr != nil {
		return nil, fmt.Errorf("failed to write command: %w", werr)
	}

	ctxWait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	rawOut, err2 := sess.readUntilMarkerInBuffer(ctxWait, startOffset)
	if err2 != nil && err2 != context.DeadlineExceeded && err2 != context.Canceled && err2 != io.EOF {
		return nil, err2
	}

	norm := normalizeNewlines(rawOut)
	filtered := filterOutCommandLines(norm, input.Command)
	final := strings.TrimSpace(filtered)

	return mcp.NewToolResultText(final), nil
}

func (sm *SessionManager) handleRunScreen(ctx context.Context, request mcp.CallToolRequest, input RunScreenInput) (*mcp.CallToolResult, error) {
	sess, err := sm.GetOrCreate(input.SessionID)
	if err != nil {
		return nil, err
	}
	sess.lastUse = time.Now()

	sess.mu.Lock()
	startOffset := len(sess.buf.Bytes())
	sess.mu.Unlock()

	data := processControlSequences(input.Command)
	data = strings.ReplaceAll(data, "\n", "\r")
	if !strings.HasSuffix(data, "\r") {
		data += "\r"
	}

	if _, werr := sess.ptmx.Write([]byte(data)); werr != nil {
		return nil, werr
	}

	select {
	case <-time.After(250 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	sess.mu.Lock()
	outChunk := ""
	if len(sess.buf.Bytes()) >= startOffset {
		chunk := sess.buf.Bytes()[startOffset:]
		outChunk = string(chunk)
	}
	sess.mu.Unlock()

	outChunk = normalizeNewlines(outChunk)
	if !input.RawOutput {
		outChunk = filterAnsiSequences(outChunk)
	}

	return mcp.NewToolResultText(outChunk), nil
}

// ---------------------------------------------------------------------
// main
// ---------------------------------------------------------------------

func main() {
	logFile, err := os.OpenFile(
		fmt.Sprintf("/tmp/mcpterm.%d.log", os.Getpid()),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND,
		0644,
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create log file: %v\n", err)
		os.Exit(1)
	}
	defer logFile.Close()
	lg := log.New(logFile, "[MCPTERM-SERVER] ", log.LstdFlags)

	sm := NewSessionManager(lg)
	defer sm.Close()

	runTool := mcp.NewTool("run",
		mcp.WithDescription("Execute a command in the same bash session."),
		mcp.WithString("command",
			mcp.Required(),
			mcp.Description("The command to run"),
		),
		mcp.WithString("sessionId",
			mcp.Required(),
			mcp.Description("The session ID to run the command in"),
		),
	)

	runScreenTool := mcp.NewTool("runScreen",
		mcp.WithDescription("Send input to the bash session, read partial output. Useful for TUI apps."),
		mcp.WithString("command",
			mcp.Required(),
			mcp.Description("The command to run"),
		),
		mcp.WithString("sessionId",
			mcp.Required(),
			mcp.Description("The session ID to run the command in"),
		),
		mcp.WithBoolean("rawOutput",
			mcp.Description("If true, include ANSI escape sequences"),
		),
	)

	s := server.NewMCPServer(
		"mcpterm",
		Version,
		server.WithToolCapabilities(false),
	)

	s.AddTool(runTool, mcp.NewTypedToolHandler(sm.handleRun))
	s.AddTool(runScreenTool, mcp.NewTypedToolHandler(sm.handleRunScreen))

	lg.Printf("Starting server...")

	if err := server.ServeStdio(s, server.WithErrorLogger(lg)); err != nil {
		lg.Printf("Server error: %v", err)
		os.Exit(1)
	}
}
