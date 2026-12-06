package k8s

import (
	"context"
	"testing"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
)

func TestInspectorSimulatedAndUnavailableModes(t *testing.T) {
	cfg := config.Default()
	cfg.MockMode = true
	ins := NewInspector(cfg)

	top := ins.GetTopology(context.Background())
	if !top.MockMode || top.ObservationKind != events.ObservationSimulated {
		t.Fatalf("expected simulated topology in mock mode, got %+v", top)
	}
	if !top.Placement.DistinctNodesVerified || top.Placement.PrefillNode == top.Placement.DecodeNode {
		t.Fatalf("expected distinct simulated nodes for prefill and decode")
	}

	podName, nodeName, role, _ := ins.ResolveEndpoint(context.Background(), "10.24.0.11:8000")
	if podName != "qwen25-pd-disagg-prefill-sim-0" || role != "prefill" || nodeName == "" {
		t.Fatalf("unexpected resolved endpoint: pod=%s node=%s role=%s", podName, nodeName, role)
	}

	// Live mode outside K8s cluster should return ObservationUnavailable cleanly without panicking
	liveCfg := config.Default()
	liveCfg.MockMode = false
	liveIns := NewInspector(liveCfg)
	liveTop := liveIns.GetTopology(context.Background())
	if liveTop.ObservationKind != events.ObservationUnavailable {
		t.Fatalf("expected unavailable topology when outside cluster in live mode, got %s", liveTop.ObservationKind)
	}
}

func TestInClusterTLSConfigAndPodPreference(t *testing.T) {
	tlsCfg := buildInClusterTLSConfig("/nonexistent/ca.crt")
	if tlsCfg.InsecureSkipVerify {
		t.Fatalf("expected InsecureSkipVerify to be false")
	}
	if tlsCfg.MinVersion < 0x0303 { // tls.VersionTLS12
		t.Fatalf("expected TLS 1.2 minimum version, got %x", tlsCfg.MinVersion)
	}

	readyPod := WorkerPodInfo{Name: "prefill-new", Phase: "Running", Ready: true}
	terminatingPod := WorkerPodInfo{Name: "prefill-old", Phase: "Terminating", Ready: false}
	if preferWorkerPod(readyPod, terminatingPod) {
		t.Fatalf("expected Ready pod not to be overwritten by Terminating pod")
	}
	if !preferWorkerPod(terminatingPod, readyPod) {
		t.Fatalf("expected Ready pod to replace Terminating pod")
	}
}
