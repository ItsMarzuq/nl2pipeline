const API_BASE_URL = (import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/$/, '');
const TUNNEL_HEADERS = { 'ngrok-skip-browser-warning': 'true' };

async function readError(response, fallback) {
  try {
    const text = await response.text();
    if (!text) return fallback;

    try {
      const json = JSON.parse(text);
      return json.detail || json.message || text;
    } catch {
      return text;
    }
  } catch {
    return fallback;
  }
}

export async function getHealth(signal) {
  const response = await fetch(`${API_BASE_URL}/health`, { signal, headers: TUNNEL_HEADERS });
  if (!response.ok) {
    throw new Error(await readError(response, `Health check failed: HTTP ${response.status}`));
  }
  return response.json();
}

export async function getEnvironments(signal) {
  const response = await fetch(`${API_BASE_URL}/environments`, { signal, headers: TUNNEL_HEADERS });
  if (!response.ok) {
    throw new Error(await readError(response, `Environment request failed: HTTP ${response.status}`));
  }
  return response.json();
}

export async function getRuns({ limit = 12, signal } = {}) {
  const params = new URLSearchParams({ limit: String(limit) });
  const response = await fetch(`${API_BASE_URL}/runs?${params.toString()}`, { signal, headers: TUNNEL_HEADERS });
  if (!response.ok) {
    throw new Error(await readError(response, `Run history request failed: HTTP ${response.status}`));
  }
  return response.json();
}

function parseSseFrame(frame) {
  let eventName = 'message';
  const dataLines = [];

  for (const rawLine of frame.split(/\r?\n/)) {
    const line = rawLine.trimEnd();
    if (!line || line.startsWith(':')) continue;

    if (line.startsWith('event:')) {
      eventName = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      dataLines.push(line.slice(5).trimStart());
    }
  }

  const dataText = dataLines.join('\n');
  let data = {};

  if (dataText) {
    try {
      data = JSON.parse(dataText);
    } catch {
      data = { raw: dataText };
    }
  }

  if (eventName === 'message' && data && typeof data === 'object') {
    eventName = data.event || data.type || data.stage || eventName;
  }

  return { event: String(eventName || 'message'), data };
}

export async function streamGenerate(prompt, onEvent, { environmentOverride = null, signal } = {}) {
  const response = await fetch(`${API_BASE_URL}/generate`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Accept: 'text/event-stream',
      ...TUNNEL_HEADERS,
    },
    body: JSON.stringify({
      prompt,
      environment_override: environmentOverride,
    }),
    signal,
  });

  if (!response.ok) {
    throw new Error(await readError(response, `Generation failed: HTTP ${response.status}`));
  }

  if (!response.body) {
    throw new Error('The backend returned no streaming response body.');
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let finalResult = null;
  let sawDone = false;

  const handleFrame = (frame) => {
    if (!frame.trim()) return;

    const parsed = parseSseFrame(frame);
    onEvent?.(parsed.event, parsed.data);

    if (parsed.event === 'done') {
      sawDone = true;
      finalResult = parsed.data;
    }
  };

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;

    buffer += decoder.decode(value, { stream: true });
    const frames = buffer.split(/\r?\n\r?\n/);
    buffer = frames.pop() || '';
    frames.forEach(handleFrame);
  }

  buffer += decoder.decode();
  if (buffer.trim()) handleFrame(buffer);

  if (!sawDone) {
    throw new Error('The generation stream ended before the backend sent a final done event.');
  }

  return finalResult;
}

export { API_BASE_URL };
