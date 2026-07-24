import { RefreshCw } from 'lucide-react';

function statusCopy(status) {
  if (status === 'online') return 'System Ready';
  if (status === 'checking') return 'Connecting';
  return 'Offline';
}

export default function Header({ backend }) {
  const label = statusCopy(backend?.status);

  return (
    <header className="app-header">
      <div>
        <h1>NL2Pipeline</h1>
        <p>Natural Language-to-Code for Big Data Orchestration</p>
      </div>
      <div className={`system-indicator status-${backend?.status || 'offline'}`}>
        <span aria-hidden="true" />
        <strong>{label}</strong>
        {backend?.status === 'offline' && (
          <button type="button" onClick={() => backend?.refresh?.()} aria-label="Retry backend connection">
            <RefreshCw size={14} />
          </button>
        )}
      </div>
    </header>
  );
}
