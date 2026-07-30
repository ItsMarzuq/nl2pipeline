import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import CodeViewer from './components/CodeViewer';
import EnvironmentMetadata from './components/EnvironmentMetadata';
import GenerationProgress from './components/GenerationProgress';
import Header from './components/Header';
import PipelineInput from './components/PipelineInput';
import RecentGenerations from './components/RecentGenerations';
import Toast from './components/Toast';
import ValidationResults from './components/ValidationResults';
import useBackendHealth from './hooks/useBackendHealth';
import { getEnvironments, getRuns, streamGenerate } from './services/api';

const FALLBACK_EXAMPLES = [
  'Read GDELT events from Kafka and write each event to Cassandra.',
  'Filter GDELT events where country is IRL and save them to Cassandra.',
  'Filter Amazon reviews to verified purchases with star ratings of 4 or higher and save them to Cassandra.',
];

const BASE_STAGES = [
  { key: 'generate', label: 'Generating Code', detail: 'Waiting for a pipeline request', status: 'pending', visible: true },
  { key: 'lint', label: 'Linting', detail: 'Ruff validation has not started', status: 'pending', visible: true },
  { key: 'execute', label: 'Executing Pipeline', detail: 'Spark execution has not started', status: 'pending', visible: true },
  { key: 'validate', label: 'Validating Output', detail: 'Output validation has not started', status: 'pending', visible: true },
  { key: 'correct', label: 'Error Correction', detail: 'Shown when validation fails and the backend retries', status: 'pending', visible: false },
  { key: 'complete', label: 'Completed', detail: 'Awaiting final backend result', status: 'pending', visible: true },
];

const HISTORY_STORAGE_KEY = 'nl2pipeline.recentRuns';
const HISTORY_LIMIT = 5;

function createStages() {
  return BASE_STAGES.map((stage) => ({ ...stage }));
}

function patchStages(stages, updates) {
  return stages.map((stage) => (
    updates[stage.key] ? { ...stage, ...updates[stage.key] } : stage
  ));
}

function asArray(value) {
  return Array.isArray(value) ? value : [];
}

function getExamplePrompts(environment) {
  const examples = asArray(environment?.example_prompts)
    .map((item) => (typeof item === 'string' ? item : item?.prompt))
    .filter(Boolean);

  return examples.length ? examples : FALLBACK_EXAMPLES;
}

function getAttemptNumber(data, fallback = 1) {
  const raw = data?.attempt ?? data?.attempt_number ?? data?.attemptNo ?? data?.attempts;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function getCode(data) {
  return (
    data?.code ||
    data?.generated_code ||
    data?.final_code ||
    data?.pipeline_code ||
    data?.result?.code ||
    data?.output?.code ||
    ''
  );
}

function normaliseAttemptStatus(status) {
  const value = String(status || '').toLowerCase();
  if (['pass', 'passed', 'success', 'successful', 'ok'].includes(value)) return 'passed';
  if (['fail', 'failed', 'failure', 'error'].includes(value)) return 'failed';
  if (['running', 'processing'].includes(value)) return 'running';
  return 'pending';
}

function getMessage(data, event) {
  const direct = data?.message || data?.error || data?.detail || data?.reason;
  if (typeof direct === 'string' && direct.trim()) return direct;
  if (typeof data?.raw === 'string' && data.raw.trim()) return data.raw;

  if (event === 'metadata_loaded') {
    return typeof data?.env_chars === 'number'
      ? `Environment metadata loaded (${data.env_chars} characters)`
      : 'Environment metadata loaded';
  }

  if (event === 'inference_complete') {
    const code = getCode(data);
    return code ? `Model generated ${code.split('\n').length} lines of Python` : 'Model inference completed';
  }

  return event.replaceAll('_', ' ');
}

function getLastAttemptError(data) {
  const log = asArray(data?.attempt_log);
  const lastFailed = [...log].reverse().find((item) => item?.error);
  return lastFailed?.error || '';
}

function isSuccessfulDone(data) {
  if (typeof data?.success === 'boolean') return data.success;

  const status = String(data?.status || data?.final_status || '').toLowerCase();
  if (['failed', 'failure', 'error', 'fail'].includes(status)) return false;
  if (['passed', 'pass', 'success', 'successful', 'ok'].includes(status)) return true;

  const attemptLog = asArray(data?.attempt_log);
  const lastAttempt = attemptLog[attemptLog.length - 1];
  if (lastAttempt) return normaliseAttemptStatus(lastAttempt.status) === 'passed';

  return Boolean(getCode(data));
}

function mergeAttemptLog(previousAttempts, finalData, finalCode) {
  const map = new Map(previousAttempts.map((attempt) => [attempt.number, attempt]));
  const log = asArray(finalData?.attempt_log);

  log.forEach((item, index) => {
    const number = getAttemptNumber(item, index + 1);
    const existing = map.get(number) || { number };
    map.set(number, {
      ...existing,
      number,
      status: normaliseAttemptStatus(item.status),
      error: item.error || existing.error || '',
      llmLatencyMs: item.llm_latency_ms ?? existing.llmLatencyMs,
      harnessLatencyMs: item.harness_latency_ms ?? existing.harnessLatencyMs,
      code: existing.code || (number === getAttemptNumber(finalData, log.length || number) ? finalCode : ''),
    });
  });

  if (!map.size && finalCode) {
    const number = getAttemptNumber(finalData, 1);
    map.set(number, {
      number,
      status: isSuccessfulDone(finalData) ? 'passed' : 'failed',
      error: getLastAttemptError(finalData),
      code: finalCode,
    });
  }

  return [...map.values()].sort((a, b) => a.number - b.number);
}

function normaliseRun(run) {
  if (!run || typeof run !== 'object') return null;

  const latency = Number(run.latency_ms);
  const attempts = Number(run.attempts ?? run.attempt_number);

  return {
    run_id: String(run.run_id || run.id || `local-${Date.now()}`),
    prompt: run.prompt || run.nl_prompt || '',
    generated_code: run.generated_code || run.code || '',
    status: run.status || 'unknown',
    error_msg: run.error_msg || run.error || '',
    attempts: Number.isFinite(attempts) && attempts > 0 ? attempts : 1,
    model_used: run.model_used || '',
    latency_ms: Number.isFinite(latency) ? latency : null,
    created_at: run.created_at || new Date().toISOString(),
  };
}

function readLocalRuns() {
  try {
    const parsed = JSON.parse(window.localStorage.getItem(HISTORY_STORAGE_KEY) || '[]');
    return limitRuns(asArray(parsed).map(normaliseRun).filter(Boolean));
  } catch {
    return [];
  }
}

function writeLocalRuns(runs) {
  try {
    window.localStorage.setItem(HISTORY_STORAGE_KEY, JSON.stringify(limitRuns(runs)));
  } catch {
    // Browser storage is only a fallback; failure should not affect generation.
  }
}

function sortRunsByCreatedAt(runs) {
  return [...runs].sort((a, b) => (
    new Date(b.created_at || 0).getTime() - new Date(a.created_at || 0).getTime()
  ));
}

function limitRuns(runs) {
  return sortRunsByCreatedAt(runs).slice(0, HISTORY_LIMIT);
}

function mergeRuns(...groups) {
  const map = new Map();
  groups.flat().filter(Boolean).forEach((run) => {
    map.set(run.run_id, { ...(map.get(run.run_id) || {}), ...run });
  });

  return sortRunsByCreatedAt([...map.values()]);
}

function isRunPassed(status) {
  return ['pass', 'passed', 'success', 'successful', 'ok'].includes(String(status || '').toLowerCase());
}

export default function App() {
  const backend = useBackendHealth();
  const [prompt, setPrompt] = useState('');
  const [environment, setEnvironment] = useState(null);
  const [environmentLoading, setEnvironmentLoading] = useState(true);
  const [environmentError, setEnvironmentError] = useState('');
  const [stages, setStages] = useState(createStages);
  const [attempts, setAttempts] = useState([]);
  const [selectedAttempt, setSelectedAttempt] = useState(0);
  const [generatedCode, setGeneratedCode] = useState('');
  const [logs, setLogs] = useState([]);
  const [error, setError] = useState('');
  const [finalStatus, setFinalStatus] = useState('idle');
  const [isGenerating, setIsGenerating] = useState(false);
  const [latencyMs, setLatencyMs] = useState(null);
  const [elapsedSeconds, setElapsedSeconds] = useState(0);
  const [historyRuns, setHistoryRuns] = useState([]);
  const [historyLoading, setHistoryLoading] = useState(true);
  const [historyError, setHistoryError] = useState('');
  const [historyStorage, setHistoryStorage] = useState('cassandra');
  const [toast, setToast] = useState('');

  const abortControllerRef = useRef(null);
  const attemptRef = useRef(1);
  const timerRef = useRef(null);
  const startedAtRef = useRef(null);

  const examples = useMemo(() => getExamplePrompts(environment), [environment]);

  const loadEnvironment = useCallback(async (signal) => {
    setEnvironmentLoading(true);
    setEnvironmentError('');

    try {
      const payload = await getEnvironments(signal);
      setEnvironment(payload);
    } catch (err) {
      if (err?.name === 'AbortError') return;
      setEnvironmentError(err?.message || 'Unable to load environment metadata.');
      setEnvironment(null);
    } finally {
      setEnvironmentLoading(false);
    }
  }, []);

  const loadRunHistory = useCallback(async (signal) => {
    setHistoryLoading(true);
    setHistoryError('');

    try {
      const payload = await getRuns({ limit: HISTORY_LIMIT, signal });
      const backendRuns = asArray(payload?.runs).map(normaliseRun).filter(Boolean);
      const localRuns = readLocalRuns();

      if (payload?.storage === 'unavailable') {
        setHistoryRuns(localRuns);
        setHistoryStorage('local');
        setHistoryError('Backend history storage is unavailable.');
      } else {
        setHistoryRuns(limitRuns(mergeRuns(backendRuns, localRuns)));
        setHistoryStorage('cassandra');
      }
    } catch (err) {
      if (err?.name === 'AbortError') return;
      const localRuns = readLocalRuns();
      setHistoryRuns(localRuns);
      setHistoryStorage('local');
      setHistoryError(localRuns.length ? 'Backend history unavailable; showing browser-saved runs.' : 'Run history unavailable.');
    } finally {
      setHistoryLoading(false);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    loadEnvironment(controller.signal);
    loadRunHistory(controller.signal);
    return () => controller.abort();
  }, [loadEnvironment, loadRunHistory]);

  useEffect(() => () => {
    abortControllerRef.current?.abort();
    if (timerRef.current) window.clearInterval(timerRef.current);
  }, []);

  const upsertAttempt = useCallback((number, patch) => {
    setAttempts((previous) => {
      const existing = previous.find((attempt) => attempt.number === number) || {
        number,
        status: 'running',
        code: '',
        error: '',
      };
      const next = [
        ...previous.filter((attempt) => attempt.number !== number),
        { ...existing, ...patch, number },
      ];
      return next.sort((a, b) => a.number - b.number);
    });
  }, []);

  const appendLog = useCallback((event, data) => {
    setLogs((previous) => [
      ...previous,
      {
        event,
        message: getMessage(data, event),
        time: new Date().toLocaleTimeString(),
      },
    ]);
  }, []);

  const resetRunState = () => {
    setStages(patchStages(createStages(), {
      generate: { status: 'running', detail: 'Request sent to backend' },
    }));
    setAttempts([{ number: 1, status: 'running', code: '', error: '' }]);
    setSelectedAttempt(1);
    setGeneratedCode('');
    setLogs([]);
    setError('');
    setFinalStatus('running');
    setLatencyMs(null);
    setElapsedSeconds(0);
    attemptRef.current = 1;
  };

  const handleFailureEvent = (stageKey, stageLabel, data, event) => {
    const attemptNumber = getAttemptNumber(data, attemptRef.current);
    const message = getMessage(data, event);

    setError(message);
    upsertAttempt(attemptNumber, { status: 'failed', error: message });
    setStages((previous) => patchStages(previous, {
      [stageKey]: { status: 'failed', detail: `${stageLabel} failed` },
      correct: {
        status: 'running',
        detail: 'Regenerating with validation error context if retries remain',
        visible: true,
      },
    }));
  };

  const handleDone = (data) => {
    const finalCode = getCode(data);
    const finalAttempt = getAttemptNumber(data, attemptRef.current);
    const success = Boolean(finalCode) && isSuccessfulDone(data);
    const finalError = success ? '' : getLastAttemptError(data) || getMessage(data, 'done') || 'Pipeline validation failed.';

    attemptRef.current = finalAttempt;
    setSelectedAttempt(finalAttempt);
    setGeneratedCode(finalCode);
    setLatencyMs(typeof data?.latency_ms === 'number' ? data.latency_ms : null);
    setFinalStatus(success ? 'passed' : 'failed');
    setError(finalCode ? finalError : 'The backend completed but did not return generated code.');
    setAttempts((previous) => mergeAttemptLog(previous, data, finalCode));

    setStages((previous) => {
      if (success) {
        return patchStages(previous, {
          generate: { status: 'passed', detail: 'Code generated by the fine-tuned SLM' },
          lint: { status: 'passed', detail: 'Ruff validation passed' },
          execute: { status: 'passed', detail: 'Docker/Spark execution passed' },
          validate: { status: 'passed', detail: 'Output validation passed' },
          correct: {
            status: 'passed',
            detail: finalAttempt > 1 ? `Validation passed on attempt ${finalAttempt}` : 'No correction required',
            visible: finalAttempt > 1,
          },
          complete: { status: 'passed', detail: 'Validated pipeline ready' },
        });
      }

      return patchStages(previous, {
        correct: {
          status: finalAttempt > 1 ? 'failed' : previous.find((stage) => stage.key === 'correct')?.status || 'pending',
          detail: finalAttempt > 1 ? 'Correction attempts were exhausted' : 'No correction attempt was completed',
          visible: finalAttempt > 1,
        },
        complete: { status: 'failed', detail: 'Final validation did not pass' },
      });
    });

    setToast(success ? 'Pipeline validation passed.' : 'Pipeline validation failed.');

    const runRecord = normaliseRun({
      run_id: data?.run_id,
      prompt,
      generated_code: finalCode,
      status: data?.status || (success ? 'pass' : 'fail'),
      error_msg: finalError,
      attempts: finalAttempt,
      latency_ms: data?.latency_ms,
      created_at: new Date().toISOString(),
    });

    if (runRecord) {
      const updatedRuns = limitRuns(mergeRuns([runRecord], readLocalRuns()));
      writeLocalRuns(updatedRuns);
      setHistoryRuns((previous) => limitRuns(mergeRuns([runRecord], previous)));
    }
  };

  const handleStreamEvent = (rawEvent, data = {}) => {
    const event = String(rawEvent || 'message').toLowerCase();
    appendLog(event, data);

    if (event === 'done') {
      handleDone(data);
      return;
    }

    const eventAttempt = getAttemptNumber(data, attemptRef.current);
    if (eventAttempt !== attemptRef.current) {
      attemptRef.current = eventAttempt;
      setSelectedAttempt(eventAttempt);
      upsertAttempt(eventAttempt, { status: 'running' });
      setStages((previous) => patchStages(previous, {
        correct: {
          status: 'passed',
          detail: `Attempt ${eventAttempt} generated with error context`,
          visible: eventAttempt > 1,
        },
        generate: { status: 'passed', detail: `Attempt ${eventAttempt} code generated` },
        lint: { status: 'running', detail: 'Running Ruff validation' },
        execute: { status: 'pending', detail: 'Spark execution has not started' },
        validate: { status: 'pending', detail: 'Output validation has not started' },
        complete: { status: 'pending', detail: 'Awaiting final backend result' },
      }));
    }

    if (event === 'metadata_loaded') {
      setStages((previous) => patchStages(previous, {
        generate: { status: 'running', detail: 'Environment metadata loaded' },
      }));
      return;
    }

    if (event === 'inference_complete' || event === 'generation_complete') {
      const code = getCode(data);
      if (code) {
        setGeneratedCode(code);
        upsertAttempt(eventAttempt, { status: 'running', code, error: '' });
      }
      setStages((previous) => patchStages(previous, {
        generate: { status: 'passed', detail: 'Code generated by the fine-tuned SLM' },
        lint: { status: 'running', detail: 'Running Ruff validation' },
      }));
      return;
    }

    if (event === 'lint_started' || event === 'ruff_started') {
      setStages((previous) => patchStages(previous, {
        lint: { status: 'running', detail: 'Running Ruff validation' },
      }));
      return;
    }

    if (event === 'lint_passed' || event === 'ruff_passed') {
      setStages((previous) => patchStages(previous, {
        lint: { status: 'passed', detail: 'Ruff validation passed' },
        execute: { status: 'running', detail: 'Executing pipeline in Docker/Spark' },
      }));
      return;
    }

    if (event === 'lint_failed' || event === 'ruff_failed') {
      handleFailureEvent('lint', 'Ruff validation', data, event);
      return;
    }

    if (event === 'docker_started' || event === 'spark_started' || event === 'execution_started') {
      setStages((previous) => patchStages(previous, {
        execute: { status: 'running', detail: 'Executing pipeline in Docker/Spark' },
      }));
      return;
    }

    if (event === 'docker_passed' || event === 'spark_passed' || event === 'execution_passed') {
      setStages((previous) => patchStages(previous, {
        execute: { status: 'passed', detail: 'Docker/Spark execution passed' },
        validate: { status: 'running', detail: 'Validating Cassandra references and output' },
      }));
      return;
    }

    if (event === 'docker_failed' || event === 'spark_failed' || event === 'execution_failed') {
      handleFailureEvent('execute', 'Pipeline execution', data, event);
      return;
    }

    if (event === 'cassandra_started' || event === 'schema_validation_started') {
      setStages((previous) => patchStages(previous, {
        validate: { status: 'running', detail: 'Validating Cassandra references and output' },
      }));
      return;
    }

    if (event === 'cassandra_passed' || event === 'schema_validation_passed') {
      setStages((previous) => patchStages(previous, {
        validate: { status: 'passed', detail: 'Output validation passed' },
        complete: { status: 'running', detail: 'Waiting for final result' },
      }));
      return;
    }

    if (event === 'cassandra_failed' || event === 'schema_validation_failed') {
      handleFailureEvent('validate', 'Output validation', data, event);
    }
  };

  const startGeneration = async () => {
    if (!prompt.trim()) {
      setToast('Describe your pipeline before generating code.');
      return;
    }

    if (backend.status === 'offline') {
      setToast('Backend is unavailable. Check FastAPI and try again.');
      return;
    }

    abortControllerRef.current?.abort();
    if (timerRef.current) window.clearInterval(timerRef.current);

    const controller = new AbortController();
    abortControllerRef.current = controller;
    resetRunState();
    setIsGenerating(true);

    startedAtRef.current = performance.now();
    timerRef.current = window.setInterval(() => {
      setElapsedSeconds((performance.now() - startedAtRef.current) / 1000);
    }, 100);

    try {
      await streamGenerate(prompt, handleStreamEvent, { signal: controller.signal });
    } catch (err) {
      if (err?.name === 'AbortError') return;

      const message = err?.message || 'Generation failed.';
      setError(message);
      setFinalStatus('failed');
      setStages((previous) => patchStages(previous, {
        generate: {
          status: previous.find((stage) => stage.key === 'generate')?.status === 'passed' ? 'passed' : 'failed',
          detail: previous.find((stage) => stage.key === 'generate')?.status === 'passed'
            ? 'Code generation completed before the stream failed'
            : 'Backend request failed',
        },
        complete: { status: 'failed', detail: 'Generation failed before completion' },
      }));
      setToast(`Generation failed: ${message}`);
    } finally {
      if (timerRef.current) window.clearInterval(timerRef.current);
      timerRef.current = null;
      abortControllerRef.current = null;
      setIsGenerating(false);
    }
  };

  const selectedAttemptData = attempts.find((attempt) => attempt.number === selectedAttempt);
  const visibleCode = selectedAttemptData ? selectedAttemptData.code : generatedCode;

  const openHistoryRun = (run) => {
    const normalised = normaliseRun(run);
    if (!normalised) return;

    const passed = isRunPassed(normalised.status);
    const attemptNumber = normalised.attempts || 1;

    setPrompt(normalised.prompt);
    setGeneratedCode(normalised.generated_code);
    setAttempts([{
      number: attemptNumber,
      status: passed ? 'passed' : 'failed',
      code: normalised.generated_code,
      error: normalised.error_msg || '',
    }]);
    setSelectedAttempt(attemptNumber);
    setLatencyMs(normalised.latency_ms);
    setElapsedSeconds(0);
    setFinalStatus(passed ? 'passed' : 'failed');
    setError(normalised.error_msg || '');
    setLogs([{
      event: 'history_loaded',
      message: `Loaded stored run ${normalised.run_id.slice(0, 8)}`,
      time: new Date().toLocaleTimeString(),
    }]);
    setStages(patchStages(createStages(), {
      generate: {
        status: normalised.generated_code ? 'passed' : 'failed',
        detail: 'Loaded generated code from run history',
      },
      lint: {
        status: passed ? 'passed' : 'pending',
        detail: passed ? 'Stored run passed validation' : 'Stage details are not stored for this run',
      },
      execute: {
        status: passed ? 'passed' : 'pending',
        detail: passed ? 'Stored run passed execution' : 'Stage details are not stored for this run',
      },
      validate: {
        status: passed ? 'passed' : 'failed',
        detail: passed ? 'Stored run passed output validation' : 'Stored run ended with an error',
      },
      complete: {
        status: passed ? 'passed' : 'failed',
        detail: passed ? 'Stored pipeline loaded' : 'Stored failed run loaded',
      },
    }));
    setToast('Stored run loaded.');
  };

  const downloadCode = () => {
    if (!visibleCode) return;

    const blob = new Blob([visibleCode], { type: 'text/x-python' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'generated_pipeline.py';
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
    setToast('generated_pipeline.py downloaded.');
  };

  return (
    <div className="app-page">
      <Header backend={backend} />

      <main className="app-layout">
        <div className="primary-column">
          <PipelineInput
            prompt={prompt}
            onPromptChange={setPrompt}
            onGenerate={startGeneration}
            isGenerating={isGenerating}
            backendStatus={backend.status}
            examples={examples}
          />

          <GenerationProgress
            stages={stages}
            attempts={attempts}
            selectedAttempt={selectedAttempt}
            onSelectAttempt={setSelectedAttempt}
            logs={logs}
            hasStarted={finalStatus !== 'idle'}
          />

          <CodeViewer
            code={visibleCode}
            onCopy={() => setToast('Code copied to clipboard.')}
            onDownload={downloadCode}
          />
        </div>

        <aside className="side-column">
          <ValidationResults
            stages={stages}
            attempts={attempts}
            latencyMs={latencyMs}
            elapsedSeconds={elapsedSeconds}
            isGenerating={isGenerating}
            finalStatus={finalStatus}
            error={error}
          />
          <EnvironmentMetadata
            environment={environment}
            loading={environmentLoading}
            error={environmentError}
            onRefresh={() => loadEnvironment()}
            compact
          />
          <RecentGenerations
            runs={historyRuns}
            loading={historyLoading}
            error={historyError}
            storage={historyStorage}
            onRefresh={() => loadRunHistory()}
            onSelectRun={openHistoryRun}
          />
        </aside>
      </main>

      <Toast message={toast} onClose={() => setToast('')} />
    </div>
  );
}
