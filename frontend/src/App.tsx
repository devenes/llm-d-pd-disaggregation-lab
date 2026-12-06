import React, { useCallback, useEffect, useState } from 'react';
import {
  Network,
  Clock,
  FlaskConical,
  BookOpen,
  RefreshCw,
  Cpu,
  Radio,
} from 'lucide-react';
import type {
  ConfigSnapshot,
  TopologySnapshot,
  MetricsSnapshot,
  RequestRecord,
  BenchmarkSummary,
  BenchmarkRunConfig,
} from './types/pd';
import { ScreenTopology } from './components/ScreenTopology';
import { ScreenTimeline } from './components/ScreenTimeline';
import { ScreenExperiments } from './components/ScreenExperiments';
import { ScreenLearningLab } from './components/ScreenLearningLab';
import { ObservationBadge } from './components/ObservationBadge';
import {
  normalizeConfig,
  normalizeTopology,
  normalizeMetrics,
  normalizeRequests,
  normalizeBenchmarks,
} from './utils/normalize';

export type ScreenTab = 'topology' | 'timeline' | 'experiments' | 'learning';

async function extractErrorMessage(response: Response): Promise<string> {
  try {
    const body = await response.json();
    if (typeof body?.error?.message === 'string' && body.error.message) {
      return body.error.message;
    }
    if (typeof body?.message === 'string' && body.message) {
      return body.message;
    }
  } catch {
    // Fallback to HTTP status text when body is not JSON
  }
  return `Request failed with HTTP ${response.status}${response.statusText ? ` (${response.statusText})` : ''}`;
}

export const App: React.FC = () => {
  const [activeTab, setActiveTab] = useState<ScreenTab>('topology');
  const [config, setConfig] = useState<ConfigSnapshot | null>(null);
  const [topology, setTopology] = useState<TopologySnapshot | null>(null);
  const [metrics, setMetrics] = useState<MetricsSnapshot | null>(null);
  const [requests, setRequests] = useState<RequestRecord[]>([]);
  const [benchmarks, setBenchmarks] = useState<BenchmarkSummary[]>([]);
  const [selectedRequestId, setSelectedRequestId] = useState<string | null>(
    null
  );

  const [isStreaming, setIsStreaming] = useState<boolean>(false);
  const [streamingText, setStreamingText] = useState<string>('');
  const [activeStage, setActiveStage] = useState<string | null>(null);
  const [requestError, setRequestError] = useState<string | null>(null);
  const [isRunningBenchmark, setIsRunningBenchmark] = useState<boolean>(false);
  const [benchmarkError, setBenchmarkError] = useState<string | null>(null);

  const fetchAll = useCallback(async () => {
    try {
      const [cfgRes, topoRes, metRes, reqRes, benchRes] = await Promise.all([
        fetch('/api/config'),
        fetch('/api/topology'),
        fetch('/api/metrics'),
        fetch('/api/requests'),
        fetch('/api/benchmarks'),
      ]);

      if (cfgRes.ok) setConfig(normalizeConfig(await cfgRes.json()));
      if (topoRes.ok) setTopology(normalizeTopology(await topoRes.json()));
      if (metRes.ok) setMetrics(normalizeMetrics(await metRes.json()));
      if (reqRes.ok) {
        setRequests(normalizeRequests(await reqRes.json()));
      }
      if (benchRes.ok) {
        setBenchmarks(normalizeBenchmarks(await benchRes.json()));
      }
    } catch {
      // Ignore transient network errors during background refresh
    }
  }, []);

  useEffect(() => {
    void fetchAll();
    const timer = setInterval(() => {
      void fetchAll();
    }, 5000);
    return () => clearInterval(timer);
  }, [fetchAll]);

  const handleSendRequest = async (
    prompt: string,
    maxTokens: number,
    temperature: number
  ) => {
    setIsStreaming(true);
    setStreamingText('');
    setRequestError(null);
    setActiveStage('request_received');
    let failed = false;

    const processSseLine = (rawLine: string) => {
      const line = rawLine.trim();
      if (!line.startsWith('data:')) return;
      const payload = line.slice(5).trim();
      if (!payload || payload === '[DONE]') return;

      try {
        const parsed = JSON.parse(payload);
        if (parsed.error?.message) {
          failed = true;
          setRequestError(String(parsed.error.message));
          setActiveStage('request_failed');
          return;
        }
        if (parsed.type && parsed.request_id) {
          setActiveStage(parsed.type);
        } else if (
          Array.isArray(parsed.choices) &&
          parsed.choices.length > 0
        ) {
          const choice = parsed.choices[0];
          const tok = choice.text ?? choice.delta?.content ?? '';
          if (tok) {
            setStreamingText((prev) => prev + tok);
            setActiveStage('decode_token');
          }
        }
      } catch {
        // ignore non-json SSE line
      }
    };

    try {
      const response = await fetch('/api/infer', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          prompt,
          max_tokens: maxTokens,
          temperature,
          stream: true,
        }),
      });

      const reqIdHeader = response.headers.get('X-Request-ID');
      if (reqIdHeader) {
        setSelectedRequestId(reqIdHeader);
      }

      if (!response.ok) {
        failed = true;
        setRequestError(await extractErrorMessage(response));
        return;
      }

      if (response.body) {
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });

          const lines = buffer.split('\n');
          buffer = lines.pop() ?? '';
          for (const rawLine of lines) {
            processSseLine(rawLine);
          }
        }
        buffer += decoder.decode();
        if (buffer.trim()) {
          for (const rawLine of buffer.split('\n')) {
            processSseLine(rawLine);
          }
        }
      }
    } catch (err) {
      failed = true;
      setRequestError(
        err instanceof Error ? err.message : 'Network error sending inference request'
      );
    } finally {
      setIsStreaming(false);
      setActiveStage(failed ? 'request_failed' : 'request_completed');
      await fetchAll();
    }
  };

  const handleRunBenchmark = async (cfg: BenchmarkRunConfig) => {
    setIsRunningBenchmark(true);
    setBenchmarkError(null);
    try {
      const res = await fetch('/api/benchmarks/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          ...cfg,
          prompt_profile: cfg.prompt_preset,
          measured_requests: cfg.repetitions,
        }),
      });
      if (!res.ok) {
        setBenchmarkError(await extractErrorMessage(res));
        return;
      }
      await fetchAll();
    } catch (err) {
      setBenchmarkError(
        err instanceof Error ? err.message : 'Network error running benchmark'
      );
    } finally {
      setIsRunningBenchmark(false);
    }
  };

  const execMode =
    topology?.execution_mode ?? config?.execution_mode ?? 'live';
  const isSimulated = execMode === 'simulated';
  const latestRequest = requests[0] ?? null;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 flex flex-col">
      {/* Execution Mode Banner */}
      <div
        data-testid="execution-mode-banner"
        className={`border-b px-4 py-1.5 text-xs font-mono flex flex-wrap items-center justify-between gap-2 ${
          isSimulated
            ? 'border-fuchsia-500/40 bg-fuchsia-950/40 text-fuchsia-200'
            : 'border-emerald-500/40 bg-emerald-950/30 text-emerald-200'
        }`}
      >
        <div className="flex items-center gap-2">
          <Radio className="h-3.5 w-3.5 animate-pulse" aria-hidden="true" />
          <span data-testid="execution-mode-badge" className="font-bold uppercase">
            {isSimulated
              ? 'SIMULATED EDUCATIONAL MODE (Isolated Local Simulator)'
              : 'LIVE GKE DISAGGREGATED MODE (Real DisaggregatedSet + LWS + vLLM NIXL)'}
          </span>
        </div>
        <div className="flex items-center gap-3">
          <span>
            Namespace:{' '}
            <strong>
              {topology?.namespace ?? config?.namespace ?? 'llm-d-pd-lab'}
            </strong>
          </span>
          <span>
            Model:{' '}
            <strong>
              {topology?.model_id ??
                config?.model_id ??
                'Qwen/Qwen2.5-0.5B-Instruct'}
            </strong>
          </span>
          <ObservationBadge
            provenance={isSimulated ? 'simulated' : 'observed'}
          />
        </div>
      </div>

      {/* Main Header & Screen Navigation */}
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur px-6 py-4">
        <div className="mx-auto max-w-7xl flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="rounded-xl bg-sky-500/15 border border-sky-500/40 p-2.5">
              <Cpu className="h-6 w-6 text-sky-400" aria-hidden="true" />
            </div>
            <div>
              <h1 className="text-lg font-bold tracking-tight text-slate-100">
                llm-d Prefill/Decode Disaggregation Lab
              </h1>
              <p className="text-xs text-slate-400">
                DisaggregatedSet • LeaderWorkerSet • EPP P/D Routing • vLLM NIXL
                KV-Cache Transfer Observatory
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <nav
              aria-label="Primary"
              className="flex flex-wrap items-center gap-1 rounded-xl border border-slate-800 bg-slate-950 p-1"
            >
              <button
                type="button"
                data-testid="tab-topology"
                onClick={() => setActiveTab('topology')}
                className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                  activeTab === 'topology'
                    ? 'bg-sky-500 text-slate-950 font-semibold'
                    : 'text-slate-300 hover:text-slate-100'
                }`}
              >
                <Network className="h-3.5 w-3.5" aria-hidden="true" />
                P/D Topology
              </button>

              <button
                type="button"
                data-testid="tab-timeline"
                onClick={() => setActiveTab('timeline')}
                className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                  activeTab === 'timeline'
                    ? 'bg-sky-500 text-slate-950 font-semibold'
                    : 'text-slate-300 hover:text-slate-100'
                }`}
              >
                <Clock className="h-3.5 w-3.5" aria-hidden="true" />
                Request Timeline ({requests.length})
              </button>

              <button
                type="button"
                data-testid="tab-experiments"
                onClick={() => setActiveTab('experiments')}
                className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                  activeTab === 'experiments'
                    ? 'bg-sky-500 text-slate-950 font-semibold'
                    : 'text-slate-300 hover:text-slate-100'
                }`}
              >
                <FlaskConical className="h-3.5 w-3.5" aria-hidden="true" />
                Experiments ({benchmarks.length})
              </button>

              <button
                type="button"
                data-testid="tab-learning"
                onClick={() => setActiveTab('learning')}
                className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                  activeTab === 'learning'
                    ? 'bg-sky-500 text-slate-950 font-semibold'
                    : 'text-slate-300 hover:text-slate-100'
                }`}
              >
                <BookOpen className="h-3.5 w-3.5" aria-hidden="true" />
                Learning Lab
              </button>
            </nav>

            <button
              type="button"
              data-testid="refresh-state-btn"
              onClick={() => void fetchAll()}
              title="Refresh cluster state and metrics"
              aria-label="Refresh cluster state and metrics"
              className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-2 text-xs text-slate-200 hover:bg-slate-700 transition"
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main className="mx-auto w-full max-w-7xl flex-1 px-6 py-6">
        {activeTab === 'topology' && (
          <ScreenTopology
            topology={topology}
            metrics={metrics}
            latestRequest={latestRequest}
            activeStage={activeStage}
            streamingText={streamingText}
            isStreaming={isStreaming}
            requestError={requestError}
            onSendRequest={handleSendRequest}
          />
        )}

        {activeTab === 'timeline' && (
          <ScreenTimeline
            requests={requests}
            selectedRequestId={selectedRequestId}
            onSelectRequest={(id) => setSelectedRequestId(id)}
          />
        )}

        {activeTab === 'experiments' && (
          <ScreenExperiments
            benchmarks={benchmarks}
            isRunningBenchmark={isRunningBenchmark}
            benchmarkError={benchmarkError}
            onRunBenchmark={handleRunBenchmark}
          />
        )}

        {activeTab === 'learning' && <ScreenLearningLab />}
      </main>
    </div>
  );
};

export default App;
