import { Check, Clock3, History, RefreshCw, X } from 'lucide-react';

const HISTORY_DISPLAY_LIMIT = 5;

function isPassed(status) {
  return ['pass', 'passed', 'success', 'successful', 'ok'].includes(String(status || '').toLowerCase());
}

function statusLabel(status) {
  return isPassed(status) ? 'Passed' : 'Failed';
}

function formatDate(value) {
  if (!value) return 'Just now';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return 'Recent';
  return date.toLocaleString([], {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });
}

function formatLatency(latencyMs) {
  if (typeof latencyMs !== 'number') return '-';
  return `${(latencyMs / 1000).toFixed(1)} s`;
}

function shortId(runId) {
  return String(runId || '').slice(0, 8) || 'local';
}

function latestRuns(runs) {
  return [...(Array.isArray(runs) ? runs : [])]
    .sort((a, b) => (
      new Date(b?.created_at || 0).getTime() - new Date(a?.created_at || 0).getTime()
    ))
    .slice(0, HISTORY_DISPLAY_LIMIT);
}

export default function RecentGenerations({
  runs,
  loading,
  error,
  storage,
  onRefresh,
  onSelectRun,
}) {
  const visibleRuns = latestRuns(runs);

  return (
    <section className="panel history-panel">
      <div className="history-heading">
        <div>
          <span className="eyebrow">Stored runs</span>
          <h2>Recent Generations</h2>
          <p>{storage === 'local' ? 'Showing browser-saved runs while backend history is unavailable.' : 'Stored completed pipeline generations.'}</p>
        </div>
        <button type="button" onClick={onRefresh} disabled={loading} aria-label="Refresh run history">
          <RefreshCw size={14} className={loading ? 'spin-icon' : ''} />
        </button>
      </div>

      {error && <div className="history-warning">{error}</div>}

      <div className="history-list">
        {loading && !visibleRuns.length && (
          <div className="history-empty">
            <History size={18} />
            <span>Loading recent runs...</span>
          </div>
        )}

        {!loading && !visibleRuns.length && (
          <div className="history-empty">
            <History size={18} />
            <span>No completed runs yet.</span>
          </div>
        )}

        {visibleRuns.map((run) => {
          const passed = isPassed(run.status);
          return (
            <button type="button" key={run.run_id} onClick={() => onSelectRun(run)}>
              <span className={`history-status ${passed ? 'passed' : 'failed'}`}>
                {passed ? <Check size={13} /> : <X size={13} />}
              </span>
              <span className="history-run-main">
                <strong>{run.prompt || 'Untitled pipeline request'}</strong>
                <small>
                  <code>{shortId(run.run_id)}</code>
                  {formatDate(run.created_at)}
                </small>
              </span>
              <span className="history-run-meta">
                <b>{statusLabel(run.status)}</b>
                <small>
                  <Clock3 size={12} />
                  {formatLatency(run.latency_ms)}
                </small>
              </span>
            </button>
          );
        })}
      </div>
    </section>
  );
}
