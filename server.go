package vaporwave

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
)

// Server handles HTTP requests from the storage controller
type Server struct {
	hook   *ComputeHook
	server *http.Server
}

// NewServer creates a new HTTP server
func NewServer(h *ComputeHook) *Server {
	return &Server{
		hook: h,
	}
}

// Start begins listening for HTTP requests
func (s *Server) Start(addr string) error {
	mux := http.NewServeMux()

	mux.HandleFunc("/notify-attach", s.handleNotifyAttach)
	mux.HandleFunc("/notify-safekeepers", s.handleNotifySafekeepers)
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/", s.handleRoot)

	s.server = &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	slog.Info("starting HTTP server", "addr", addr)

	if err := s.server.ListenAndServe(); err != http.ErrServerClosed {
		return fmt.Errorf("server failed: %w", err)
	}

	return nil
}

// Shutdown gracefully shuts down the server
func (s *Server) Shutdown(ctx context.Context) error {
	if s.server == nil {
		return nil
	}
	return s.server.Shutdown(ctx)
}

// handleNotifyAttach processes pageserver attachment notifications
func (s *Server) handleNotifyAttach(w http.ResponseWriter, r *http.Request) {
	err := func() error {
		if r.Method != http.MethodPut {
			return fmt.Errorf("method not allowed: %s", r.Method)
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			return fmt.Errorf("failed to read request body: %w", err)
		}
		defer r.Body.Close()

		// Log raw payload for debugging
		slog.Debug("received notify-attach", "body", string(body))

		var req NotifyAttachRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return fmt.Errorf("failed to parse JSON: %w", err)
		}

		slog.Info("received attachment notification",
			"tenant_id", req.TenantID,
			"shard_count", len(req.Shards),
			"stripe_size", req.StripeSize)

		// Queue notification for async processing
		s.hook.QueueAttach(req)

		w.WriteHeader(http.StatusOK)
		return json.NewEncoder(w).Encode(map[string]string{
			"status":  "queued",
			"message": "pageserver attach queued",
		})
	}()

	if err != nil {
		slog.Error("failed to handle notify-attach", "error", err.Error())
		statusCode := http.StatusInternalServerError
		if err.Error()[:6] == "method" {
			statusCode = http.StatusMethodNotAllowed
		} else if err.Error()[:6] == "failed" && err.Error()[10:15] == "parse" {
			statusCode = http.StatusBadRequest
		}
		http.Error(w, err.Error(), statusCode)
	}
}

// handleNotifySafekeepers processes safekeeper notifications
func (s *Server) handleNotifySafekeepers(w http.ResponseWriter, r *http.Request) {
	err := func() error {
		if r.Method != http.MethodPut {
			return fmt.Errorf("method not allowed: %s", r.Method)
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			return fmt.Errorf("failed to read request body: %w", err)
		}
		defer r.Body.Close()

		// Log raw payload for debugging
		slog.Debug("received notify-safekeepers", "body", string(body))

		var req NotifySafekeepersRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return fmt.Errorf("failed to parse JSON: %w", err)
		}

		slog.Info("received safekeeper notification",
			"tenant_id", req.TenantID,
			"timeline_id", req.TimelineID,
			"generation", req.Generation,
			"safekeeper_count", len(req.Safekeepers))

		// Queue notification for async processing
		s.hook.QueueSafekeepers(req)

		w.WriteHeader(http.StatusOK)
		return json.NewEncoder(w).Encode(map[string]string{
			"status":  "queued",
			"message": "safekeeper notify queued",
		})
	}()

	if err != nil {
		slog.Error("failed to handle notify-safekeepers", "error", err.Error())
		statusCode := http.StatusInternalServerError
		if err.Error()[:6] == "method" {
			statusCode = http.StatusMethodNotAllowed
		} else if err.Error()[:6] == "failed" && err.Error()[10:15] == "parse" {
			statusCode = http.StatusBadRequest
		}
		http.Error(w, err.Error(), statusCode)
	}
}

// handleHealth provides a health check endpoint
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
	})
}

// handleRoot provides a basic status endpoint
func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "vaporwave ready\n")
}