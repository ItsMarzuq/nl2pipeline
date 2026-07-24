import { LoaderCircle, Play, Wand2 } from 'lucide-react';

const PLACEHOLDER = 'Ingest Amazon reviews from Kafka, filter reviews with ratings below 3 using Spark, and store the results in Cassandra.';

export default function PipelineInput({
  prompt,
  onPromptChange,
  onGenerate,
  isGenerating,
  backendStatus,
  examples = [],
}) {
  const backendOffline = backendStatus === 'offline';
  const disabled = isGenerating || backendOffline || !prompt.trim();

  return (
    <section className="panel input-panel prompt-hero-panel">
      <div className="section-heading">
        <div>
          <h2>Describe your data pipeline</h2>
          <p>Enter a natural-language requirement for the Kafka, Spark, and Cassandra environment.</p>
        </div>
      </div>

      <textarea
        value={prompt}
        onChange={(event) => onPromptChange(event.target.value)}
        readOnly={isGenerating}
        placeholder={PLACEHOLDER}
        aria-label="Natural language pipeline request"
      />

      <div className="input-actions">
        <button className="primary-button" type="button" onClick={onGenerate} disabled={disabled}>
          {isGenerating ? (
            <>
              <LoaderCircle size={17} className="spin-icon" />
              Generating...
            </>
          ) : (
            <>
              <Play size={17} />
              Generate Pipeline
            </>
          )}
        </button>
        {backendOffline && <span className="input-warning">Backend unavailable. The app will retry the health check automatically.</span>}
      </div>

      {examples.length > 0 && (
        <div className="example-row">
          <span>Examples</span>
          <div>
            {examples.slice(0, 3).map((example) => (
              <button
                key={example}
                type="button"
                onClick={() => onPromptChange(example)}
                disabled={isGenerating}
              >
                <Wand2 size={13} />
                {example}
              </button>
            ))}
          </div>
        </div>
      )}
    </section>
  );
}
