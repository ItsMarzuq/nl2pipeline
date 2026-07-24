import { useCallback, useEffect, useState } from 'react';
import { getHealth } from '../services/api';

function pickModelName(data) {
  if (!data || typeof data !== 'object') return 'Local SLM';
  return (
    data.model ||
    data.model_name ||
    data.ollama_model ||
    data.active_model ||
    data.model?.name ||
    'Local SLM'
  );
}

export default function useBackendHealth({ intervalMs = 10000 } = {}) {
  const [status, setStatus] = useState('checking');
  const [data, setData] = useState(null);
  const [error, setError] = useState('');

  const refresh = useCallback(async (signal) => {
    try {
      const payload = await getHealth(signal);
      setData(payload);
      setStatus('online');
      setError('');
      return payload;
    } catch (err) {
      if (err?.name === 'AbortError') throw err;
      setStatus('offline');
      setError(err?.message || 'Backend unavailable');
      throw err;
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    refresh(controller.signal).catch(() => {});

    const id = window.setInterval(() => {
      refresh().catch(() => {});
    }, intervalMs);

    return () => {
      controller.abort();
      window.clearInterval(id);
    };
  }, [intervalMs, refresh]);

  return {
    status,
    online: status === 'online',
    data,
    modelName: pickModelName(data),
    error,
    refresh,
  };
}
