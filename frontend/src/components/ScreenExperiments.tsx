import React, { useState } from 'react';
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ResponsiveContainer,
} from 'recharts';
import {
  FlaskConical,
  Play,
  Download,
  CheckCircle2,
  BarChart3,
} from 'lucide-react';
import type { BenchmarkSummary, BenchmarkRunConfig } from '../types/pd';
import { ObservationBadge } from './ObservationBadge';

interface ScreenExperimentsProps {
  benchmarks: BenchmarkSummary[];
  isRunningBenchmark: boolean;
  benchmarkError?: string | null;
  onRunBenchmark: (cfg: BenchmarkRunConfig) => Promise<void>;
}

export const ScreenExperiments: React.FC<ScreenExperimentsProps> = ({
  benchmarks,
  isRunningBenchmark,
  benchmarkError = null,
  onRunBenchmark,
}) => {
  const [name, setName] = useState<string>('Short vs Long P/D Evaluation');
  const [promptPreset, setPromptPreset] = useState<string>('short');
  const [maxTokens, setMaxTokens] = useState<number>(32);
  const [concurrency, setConcurrency] = useState<number>(1);
  const [repetitions, setRepetitions] = useState<number>(3);
  const [warmupRequests] = useState<number>(1);
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const selectedBench =
    benchmarks.find((b) => b.id === selectedId) ?? benchmarks[0] ?? null;

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (isRunningBenchmark) return;
    await onRunBenchmark({
      name,
      prompt_preset: promptPreset,
      max_tokens: maxTokens,
      temperature: 0.2,
      concurrency,
      repetitions,
      warmup_requests: warmupRequests,
    });
  };

  const handleExportJson = () => {
    if (!selectedBench) return;
    const blob = new Blob([JSON.stringify(selectedBench, null, 2)], {
      type: 'application/json',
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `${selectedBench.id}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const chartData = (selectedBench?.samples ?? []).map((s) => ({
    sample: `#${s.index + 1}`,
    TTFT_ms: Number(s.ttft_ms.toFixed(1)),
    Mean_ITL_ms: Number(s.mean_itl_ms.toFixed(1)),
    E2E_ms: Number(s.e2e_latency_ms.toFixed(1)),
  }));

  return (
    <div data-testid="screen-experiments" className="space-y-6">
      {/* Experiment Configuration Form */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
              <FlaskConical className="h-4 w-4 text-purple-400" aria-hidden="true" />
              Controlled P/D Disaggregation Benchmark Runner
            </h2>
            <p className="text-xs text-slate-400">
              Execute repeatable trials across short, medium, and long prompt
              regimes while recording before/after NIXL KV-cache transfer deltas.
            </p>
          </div>
        </div>

        <form
          data-testid="experiment-config-form"
          onSubmit={handleSubmit}
          className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-6 gap-3"
        >
          <div className="sm:col-span-2">
            <label
              htmlFor="exp-name-input"
              className="block text-xs text-slate-400 mb-1"
            >
              Experiment Label
            </label>
            <input
              id="exp-name-input"
              data-testid="exp-name-input"
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            />
          </div>

          <div>
            <label
              htmlFor="exp-preset-select"
              className="block text-xs text-slate-400 mb-1"
            >
              Prompt Length Regime
            </label>
            <select
              id="exp-preset-select"
              data-testid="exp-preset-select"
              value={promptPreset}
              onChange={(e) => setPromptPreset(e.target.value)}
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            >
              <option value="short">Short (~35 tokens)</option>
              <option value="medium">Medium (~120 tokens)</option>
              <option value="long">Long (~380 tokens)</option>
            </select>
          </div>

          <div>
            <label
              htmlFor="exp-max-tokens"
              className="block text-xs text-slate-400 mb-1"
            >
              Output Tokens
            </label>
            <input
              id="exp-max-tokens"
              data-testid="exp-max-tokens"
              type="number"
              min={4}
              max={128}
              value={maxTokens}
              onChange={(e) => setMaxTokens(Number(e.target.value) || 32)}
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 font-mono"
            />
          </div>

          <div>
            <label
              htmlFor="exp-concurrency"
              className="block text-xs text-slate-400 mb-1"
            >
              Concurrency / Reps
            </label>
            <div className="flex gap-1.5">
              <input
                id="exp-concurrency"
                data-testid="exp-concurrency"
                type="number"
                min={1}
                max={8}
                title="Concurrency"
                aria-label="Concurrency"
                value={concurrency}
                onChange={(e) => setConcurrency(Number(e.target.value) || 1)}
                className="w-1/2 rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100 font-mono"
              />
              <input
                id="exp-repetitions"
                data-testid="exp-repetitions"
                type="number"
                min={1}
                max={20}
                title="Repetitions"
                aria-label="Repetitions"
                value={repetitions}
                onChange={(e) => setRepetitions(Number(e.target.value) || 3)}
                className="w-1/2 rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100 font-mono"
              />
            </div>
          </div>

          <div className="flex items-end">
            <button
              type="submit"
              data-testid="run-benchmark-btn"
              disabled={isRunningBenchmark}
              className="w-full inline-flex items-center justify-center gap-1.5 rounded-lg bg-purple-500 px-3 py-2 text-xs font-semibold text-slate-950 hover:bg-purple-400 disabled:opacity-50 transition"
            >
              <Play className="h-3.5 w-3.5" aria-hidden="true" />
              {isRunningBenchmark ? 'Running Suite...' : 'Run Benchmark'}
            </button>
          </div>
        </form>

        {benchmarkError && (
          <div
            role="alert"
            data-testid="benchmark-error-banner"
            className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs font-mono text-rose-200"
          >
            Benchmark failed: {benchmarkError}
          </div>
        )}
      </div>

      {/* Benchmark Results Section */}
      {selectedBench ? (
        <div
          data-testid="benchmark-summary-panel"
          className="grid grid-cols-1 lg:grid-cols-12 gap-6"
        >
          {/* Left Column: Summary Metrics & Chart */}
          <div className="lg:col-span-8 space-y-6">
            <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div className="flex items-center gap-2">
                    <h3 className="text-sm font-semibold text-slate-100">
                      {selectedBench.name} ({selectedBench.id})
                    </h3>
                    <ObservationBadge provenance={selectedBench.provenance} />
                  </div>
                  <p className="text-xs text-slate-400 font-mono mt-0.5">
                    Preset: {selectedBench.config.prompt_preset} | Concurrency:{' '}
                    {selectedBench.config.concurrency} | Repetitions:{' '}
                    {selectedBench.config.repetitions} | Separate Nodes:{' '}
                    {selectedBench.verified_separate_nodes ? 'YES' : 'NO'}
                  </p>
                </div>

                <button
                  type="button"
                  data-testid="export-benchmark-json-btn"
                  onClick={handleExportJson}
                  className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 transition"
                >
                  <Download className="h-3.5 w-3.5" aria-hidden="true" />
                  Export JSON
                </button>
              </div>

              {/* Key Distributions Grid */}
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-xs font-mono">
                <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                  <div className="text-slate-400">TTFT (p50 / p95)</div>
                  <div
                    data-testid="bench-ttft-summary"
                    className="text-sm font-bold text-sky-300 mt-1"
                  >
                    {selectedBench.ttft_p50_ms.toFixed(1)} /{' '}
                    {selectedBench.ttft_p95_ms.toFixed(1)} ms
                  </div>
                  <div className="text-[11px] text-slate-500 mt-0.5">
                    Mean: {selectedBench.ttft_mean_ms.toFixed(1)} ms
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                  <div className="text-slate-400">ITL (p50 / p95)</div>
                  <div
                    data-testid="bench-itl-summary"
                    className="text-sm font-bold text-emerald-300 mt-1"
                  >
                    {selectedBench.itl_p50_ms.toFixed(1)} /{' '}
                    {selectedBench.itl_p95_ms.toFixed(1)} ms
                  </div>
                  <div className="text-[11px] text-slate-500 mt-0.5">
                    Mean: {selectedBench.itl_mean_ms.toFixed(1)} ms
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                  <div className="text-slate-400">E2E (p50 / p95)</div>
                  <div
                    data-testid="bench-e2e-summary"
                    className="text-sm font-bold text-indigo-300 mt-1"
                  >
                    {selectedBench.e2e_p50_ms.toFixed(1)} /{' '}
                    {selectedBench.e2e_p95_ms.toFixed(1)} ms
                  </div>
                  <div className="text-[11px] text-slate-500 mt-0.5">
                    Throughput: {selectedBench.mean_tokens_per_sec.toFixed(1)}{' '}
                    tok/s
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                  <div className="text-slate-400">NIXL KV Delta</div>
                  <div
                    data-testid="bench-nixl-summary"
                    className="text-sm font-bold text-cyan-300 mt-1"
                  >
                    {(selectedBench.nixl_bytes_transferred_delta / 1024).toFixed(
                      1
                    )}{' '}
                    KiB
                  </div>
                  <div className="text-[11px] text-slate-500 mt-0.5">
                    Xfers: {selectedBench.nixl_xfer_count_delta} (
                    {selectedBench.nixl_mean_xfer_ms.toFixed(2)} ms)
                  </div>
                </div>
              </div>

              {/* Latency Distribution Chart */}
              <div className="h-[250px] w-full rounded-lg border border-slate-800 bg-slate-950 p-3">
                <div className="text-xs font-semibold text-slate-300 mb-2 flex items-center gap-1.5">
                  <BarChart3 className="h-3.5 w-3.5 text-sky-400" aria-hidden="true" />
                  Per-Sample Latency Breakdown (TTFT vs Mean ITL vs E2E ms)
                </div>
                <ResponsiveContainer width="100%" height="88%">
                  <BarChart data={chartData}>
                    <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                    <XAxis dataKey="sample" stroke="#94a3b8" fontSize={11} />
                    <YAxis stroke="#94a3b8" fontSize={11} />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: '#0f172a',
                        borderColor: '#334155',
                        fontSize: 12,
                      }}
                    />
                    <Legend wrapperStyle={{ fontSize: 11 }} />
                    <Bar dataKey="TTFT_ms" name="TTFT (ms)" fill="#38bdf8" />
                    <Bar
                      dataKey="Mean_ITL_ms"
                      name="Mean ITL (ms)"
                      fill="#10b981"
                    />
                    <Bar
                      dataKey="E2E_ms"
                      name="E2E Latency (ms)"
                      fill="#818cf8"
                    />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            {/* Per-Sample Table */}
            <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
              <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
                Individual Sample Measurements
              </h4>
              <div className="table-scroll">
                <table
                  data-testid="benchmark-samples-table"
                  className="data-table text-xs font-mono"
                >
                  <thead>
                    <tr className="border-b border-slate-800 text-left text-slate-400">
                      <th scope="col" className="py-1.5 pr-2">#</th>
                      <th scope="col" className="py-1.5 px-2">Request ID</th>
                      <th scope="col" className="py-1.5 px-2">TTFT</th>
                      <th scope="col" className="py-1.5 px-2">Mean ITL</th>
                      <th scope="col" className="py-1.5 px-2">E2E</th>
                      <th scope="col" className="py-1.5 px-2">Tok/s</th>
                      <th scope="col" className="py-1.5 pl-2">Prefill → Decode Nodes</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/60">
                    {(selectedBench.samples ?? []).map((s) => (
                      <tr key={`${s.request_id || 'sample'}-${s.index}`}>
                        <td className="py-1.5 pr-2 text-slate-400">
                          {s.index + 1}
                        </td>
                        <td className="py-1.5 px-2 text-sky-300">
                          {s.request_id}
                        </td>
                        <td className="py-1.5 px-2">
                          {s.ttft_ms.toFixed(1)} ms
                        </td>
                        <td className="py-1.5 px-2 text-emerald-300">
                          {s.mean_itl_ms.toFixed(1)} ms
                        </td>
                        <td className="py-1.5 px-2 text-indigo-300">
                          {s.e2e_latency_ms.toFixed(1)} ms
                        </td>
                        <td className="py-1.5 px-2">
                          {s.tokens_per_second.toFixed(1)}
                        </td>
                        <td className="py-1.5 pl-2 text-slate-300">
                          {s.prefill_node_name} → {s.decode_node_name}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>

          {/* Right Column: Benchmark Run History & Regime Analysis */}
          <div className="lg:col-span-4 space-y-6">
            <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
                Recorded Benchmark Runs ({benchmarks.length})
              </h3>
              <div className="space-y-2 max-h-[320px] overflow-y-auto">
                {benchmarks.map((b) => (
                  <button
                    key={b.id}
                    type="button"
                    onClick={() => setSelectedId(b.id)}
                    className={`w-full text-left rounded-lg border p-3 text-xs transition ${
                      selectedBench.id === b.id
                        ? 'border-purple-400 bg-purple-500/15'
                        : 'border-slate-800 bg-slate-950 hover:border-slate-700'
                    }`}
                  >
                    <div className="flex items-center justify-between font-semibold text-slate-100">
                      <span>{b.name}</span>
                      <span className="font-mono text-[11px] text-purple-300">
                        {b.config.prompt_preset}
                      </span>
                    </div>
                    <div className="mt-1 flex items-center justify-between font-mono text-[11px] text-slate-400">
                      <span>TTFT p50: {b.ttft_p50_ms.toFixed(1)} ms</span>
                      <span>ITL p50: {b.itl_p50_ms.toFixed(1)} ms</span>
                    </div>
                  </button>
                ))}
              </div>
            </div>

            <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-2 text-xs text-slate-300">
              <div className="flex items-center gap-1.5 font-semibold text-emerald-400">
                <CheckCircle2 className="h-4 w-4" />
                <span>Interpreting P/D Trade-Offs</span>
              </div>
              <p className="leading-relaxed">
                For <strong>short prompts</strong> (~35 tokens), the 2-hop
                sidecar coordination and NIXL side-channel setup represent a
                noticeable fraction of TTFT. As <strong>prompt length</strong>{' '}
                and concurrency grow, isolating prefill on dedicated{' '}
                <code>prefill-pool</code> nodes prevents prefill compute bursts
                from stalling autoregressive decode ITL on{' '}
                <code>decode-pool</code> nodes.
              </p>
            </div>
          </div>
        </div>
      ) : (
        <div className="rounded-xl border border-slate-800 bg-slate-900/40 p-8 text-center text-xs text-slate-400">
          No benchmark suites have been executed in this session yet. Configure a
          run above and click <strong>Run Benchmark</strong>.
        </div>
      )}
    </div>
  );
};
