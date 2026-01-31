package vaporwave

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// NotificationRequest is a union type for different notification types
type NotificationRequest struct {
	Attach      *NotifyAttachRequest
	Safekeepers *NotifySafekeepersRequest
}

// ComputeHook manages webhook notifications and updates ConfigMap annotations
type ComputeHook struct {
	namespace     string
	clientset     *kubernetes.Clientset
	notifications chan NotificationRequest
	stopCh        chan struct{}
}

// NotifyAttachRequestShard represents a shard in the attach notification
type NotifyAttachRequestShard struct {
	NodeID      uint64 `json:"node_id"`
	ShardNumber uint8  `json:"shard_number"`
}

// NotifyAttachRequest is the webhook payload for /notify-attach
type NotifyAttachRequest struct {
	TenantID    string                     `json:"tenant_id"`
	PreferredAZ *string                    `json:"preferred_az"`
	StripeSize  *uint32                    `json:"stripe_size"`
	Shards      []NotifyAttachRequestShard `json:"shards"`
}

// SafekeeperInfo represents a safekeeper node
type SafekeeperInfo struct {
	ID       uint64  `json:"id"`
	Hostname *string `json:"hostname"`
}

// NotifySafekeepersRequest is the webhook payload for /notify-safekeepers
type NotifySafekeepersRequest struct {
	TenantID   string           `json:"tenant_id"`
	TimelineID string           `json:"timeline_id"`
	Generation uint32           `json:"generation"`
	Safekeepers []SafekeeperInfo `json:"safekeepers"`
}

// NewComputeHook creates a new ComputeHook instance
func NewComputeHook(namespace string) (*ComputeHook, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get in-cluster config: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create clientset: %w", err)
	}

	hook := &ComputeHook{
		namespace:     namespace,
		clientset:     clientset,
		notifications: make(chan NotificationRequest, 100),
		stopCh:        make(chan struct{}),
	}

	// Start notification processor
	go hook.processNotifications()

	return hook, nil
}

// QueueAttach queues a pageserver attachment notification for processing
func (ch *ComputeHook) QueueAttach(req NotifyAttachRequest) {
	select {
	case ch.notifications <- NotificationRequest{Attach: &req}:
		slog.Debug("queued attach notification", "tenant_id", req.TenantID)
	default:
		slog.Warn("notification queue full, dropping attach", "tenant_id", req.TenantID)
	}
}

// QueueSafekeepers queues a safekeeper notification for processing
func (ch *ComputeHook) QueueSafekeepers(req NotifySafekeepersRequest) {
	select {
	case ch.notifications <- NotificationRequest{Safekeepers: &req}:
		slog.Debug("queued safekeepers notification", "tenant_id", req.TenantID)
	default:
		slog.Warn("notification queue full, dropping safekeepers", "tenant_id", req.TenantID)
	}
}

// processNotifications processes queued notifications sequentially
func (ch *ComputeHook) processNotifications() {
	ctx := context.Background()
	for {
		select {
		case req := <-ch.notifications:
			if req.Attach != nil {
				if err := ch.UpdatePageservers(ctx, *req.Attach); err != nil {
					slog.Error("failed to process attach notification",
						"tenant_id", req.Attach.TenantID,
						"error", err.Error())
				}
			} else if req.Safekeepers != nil {
				if err := ch.UpdateSafekeepers(ctx, *req.Safekeepers); err != nil {
					slog.Error("failed to process safekeepers notification",
						"tenant_id", req.Safekeepers.TenantID,
						"error", err.Error())
				}
			}
		case <-ch.stopCh:
			slog.Info("stopping notification processor")
			return
		}
	}
}

// UpdatePageservers stores the notify-attach payload as ConfigMap annotations
func (ch *ComputeHook) UpdatePageservers(ctx context.Context, req NotifyAttachRequest) error {
	configMapName := fmt.Sprintf("tenant-%s", req.TenantID)

	// Marshal the payload to JSON
	payloadJSON, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	// Get the ConfigMap
	configMap, err := ch.clientset.CoreV1().ConfigMaps(ch.namespace).Get(ctx, configMapName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get ConfigMap %s: %w", configMapName, err)
	}

	// Update data
	if configMap.Data == nil {
		configMap.Data = make(map[string]string)
	}
	configMap.Data["pageservers"] = string(payloadJSON)
	configMap.Data["updated_at"] = fmt.Sprintf("%d", time.Now().UnixMilli())

	// Update the ConfigMap
	_, err = ch.clientset.CoreV1().ConfigMaps(ch.namespace).Update(ctx, configMap, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update ConfigMap %s: %w", configMapName, err)
	}

	slog.Info("updated pageservers data",
		"tenant_id", req.TenantID,
		"configmap", configMapName,
		"shard_count", len(req.Shards))

	return nil
}

// UpdateSafekeepers stores the notify-safekeepers payload as ConfigMap annotations
func (ch *ComputeHook) UpdateSafekeepers(ctx context.Context, req NotifySafekeepersRequest) error {
	configMapName := fmt.Sprintf("tenant-%s", req.TenantID)

	// Marshal the payload to JSON
	payloadJSON, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	// Get the ConfigMap
	configMap, err := ch.clientset.CoreV1().ConfigMaps(ch.namespace).Get(ctx, configMapName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get ConfigMap %s: %w", configMapName, err)
	}

	// Update data
	if configMap.Data == nil {
		configMap.Data = make(map[string]string)
	}
	configMap.Data["safekeepers"] = string(payloadJSON)
	configMap.Data["updated_at"] = fmt.Sprintf("%d", time.Now().UnixMilli())

	// Update the ConfigMap
	_, err = ch.clientset.CoreV1().ConfigMaps(ch.namespace).Update(ctx, configMap, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update ConfigMap %s: %w", configMapName, err)
	}

	slog.Info("updated safekeepers data",
		"tenant_id", req.TenantID,
		"timeline_id", req.TimelineID,
		"configmap", configMapName,
		"safekeeper_count", len(req.Safekeepers))

	return nil
}

// Stop gracefully shuts down the hook
func (ch *ComputeHook) Stop() {
	close(ch.stopCh)
}
