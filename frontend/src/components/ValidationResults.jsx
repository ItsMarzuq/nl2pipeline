import { AlertTriangle, Check, Clock3, LoaderCircle, Minus, X } from 'lucide-react';

const statusIcons = {
  pending: Minus,
  running: LoaderCircle,
  passed: Check,
  failed: X,
};

function labelFor(status) {
  if (status === 'passed') return 'Passed';
  if (status === 'failed') return 'Failed';
  if (status === 'running') return 'Running';
  return 'Pending';
}

function formatTime(latencyMs, elapsedSeconds, isGenerating) {
  if (typeof latencyMs === 'number') return `${(latencyMs / 1000).toFixed(1)} s`;
  if (isGenerating && typeof elapsedSeconds === 'number') return `${elapsedSeconds.toFixed(1)} s`;
  return '-';
}

function ResultRow({ label, status }) {
  const Icon = statusIcons[status] || Minus;

  return (
    <div className="validation-row">
      <span>{label}</span>
      <strong className={`result-${status}`}>
        <Icon size={14} className={status === 'running' ? 'spin-icon' : ''} />
        {labelFor(status)}
      </strong>
    </div>
  );
}

export default function ValidationResults({
  stages,
  attempts,
  latencyMs,
  elapsedSeconds,
  isGenerating,
  finalStatus,
  error,
}) {
  const byKey = Object.fromEntries(stages.map((stage) => [stage.key, stage]));
  const correctionAttempts = attempts.length ? Math.max(attempts.length - 1, 0) : null;
  const executionTime = formatTime(latencyMs, elapsedSeconds, isGenerating);

  return (
    <section className="panel validation-panel">
      <div className="section-heading">
        <div>
          <h2>Validation Results</h2>
          <p>Only values returned by the backend or derived from streamed attempts are shown.</p>
        </div>
      </div>

      <div className="validation-list">
        <ResultRow label="Syntax / Ruff" status={byKey.lint?.status || 'pending'} />
        <ResultRow label="Pipeline Execution" status={byKey.execute?.status || 'pending'} />
        <ResultRow label="Output Validation" status={byKey.validate?.status || 'pending'} />
        <div className="validation-row">
          <span>Correction Attempts</span>
          <strong>{correctionAttempts ?? '-'}</strong>
        </div>
        <div className="validation-row">
          <span>Execution Time</span>
          <strong>
            <Clock3 size={14} />
            {executionTime}
          </strong>
        </div>
      </div>

      {finalStatus === 'failed' && (
        <div className="failure-box">
          <AlertTriangle size={17} />
          <div>
            <strong>Pipeline validation failed</strong>
            <p>{error || 'The backend finished without a validated pipeline.'}</p>
          </div>
        </div>
      )}
    </section>
  );
}
