import {
  AlertTriangle,
  Check,
  ChevronDown,
  Circle,
  LoaderCircle,
  RefreshCw,
  X,
} from 'lucide-react';

const statusIcons = {
  pending: Circle,
  running: LoaderCircle,
  passed: Check,
  failed: X,
};

function visibleStages(stages) {
  return stages.filter((stage) => stage.key !== 'correct' || stage.visible);
}

function formatAttemptStatus(status) {
  if (status === 'passed') return 'Validation passed';
  if (status === 'failed') return 'Validation failed';
  if (status === 'running') return 'Running';
  return 'Pending';
}

export default function GenerationProgress({
  stages,
  attempts,
  selectedAttempt,
  onSelectAttempt,
  logs,
  hasStarted,
}) {
  const shownStages = visibleStages(stages);

  return (
    <section className="panel progress-panel">
      <div className="section-heading">
        <div>
          <h2>Generation Progress</h2>
          <p>Backend stages streamed from the FastAPI validation harness.</p>
        </div>
      </div>

      <div className="stepper">
        {shownStages.map((stage) => {
          const Icon = statusIcons[stage.status] || Circle;
          return (
            <article key={stage.key} className={`step step-${stage.status}`}>
              <span className="step-icon">
                <Icon size={15} className={stage.status === 'running' ? 'spin-icon' : ''} />
              </span>
              <div>
                <strong>{stage.label}</strong>
                <small>{stage.detail || stage.status}</small>
              </div>
            </article>
          );
        })}
      </div>

      {attempts.length > 0 && (
        <div className="attempt-strip" aria-label="Generation attempts">
          {attempts.map((attempt) => (
            <button
              type="button"
              key={attempt.number}
              className={selectedAttempt === attempt.number ? 'active' : ''}
              onClick={() => onSelectAttempt(attempt.number)}
            >
              {attempt.status === 'failed' ? <AlertTriangle size={14} /> : attempt.status === 'passed' ? <Check size={14} /> : <RefreshCw size={14} className="spin-icon" />}
              Attempt {attempt.number}
              <span>{formatAttemptStatus(attempt.status)}</span>
            </button>
          ))}
        </div>
      )}

      <details className="details-panel">
        <summary>
          <span>View Details</span>
          <ChevronDown size={16} />
        </summary>
        <pre>
          {logs.length > 0
            ? logs.map((entry) => `[${entry.time}] ${entry.event}: ${entry.message}`).join('\n')
            : hasStarted
              ? 'Waiting for backend events...'
              : 'No generation has been started.'}
        </pre>
      </details>
    </section>
  );
}
