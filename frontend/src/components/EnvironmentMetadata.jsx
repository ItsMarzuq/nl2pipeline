import { ChevronDown, Database, Layers3, RefreshCw, Server, Table2, Zap } from 'lucide-react';
import { useMemo, useState } from 'react';

function asArray(value) {
  if (Array.isArray(value)) return value;
  if (value && typeof value === 'object') {
    return Object.entries(value).map(([name, details]) => (
      details && typeof details === 'object' ? { name, ...details } : { name, value: details }
    ));
  }
  return [];
}

function nameOf(item) {
  if (typeof item === 'string') return item;
  return item?.name || item?.display_name || item?.table || item?.topic || item?.id || '';
}

function normaliseEnvironment(environment) {
  if (!environment) {
    return {
      topics: [],
      spark: null,
      tables: [],
      fields: [],
      tasks: [],
    };
  }

  const catalog = environment.user_visible_catalog || {};
  const topics = asArray(environment.services?.kafka?.topics).length
    ? asArray(environment.services?.kafka?.topics)
    : asArray(catalog.available_kafka_topics);

  const tables = asArray(environment.cassandra_tables).length
    ? asArray(environment.cassandra_tables).filter((table) => !String(nameOf(table)).includes('pipeline_runs'))
    : asArray(catalog.available_cassandra_tables);

  return {
    topics,
    spark: environment.services?.spark || null,
    tables,
    fields: asArray(environment.gdelt_schema?.fields),
    tasks: asArray(catalog.supported_pipeline_tasks),
  };
}

export default function EnvironmentMetadata({ environment, loading, error, onRefresh, compact = false }) {
  const [open, setOpen] = useState(!compact);
  const data = useMemo(() => normaliseEnvironment(environment), [environment]);
  const sparkLabel = data.spark?.supported_api || data.spark?.language || 'Spark';
  const masterLabel = data.spark?.master || 'Configured by backend';
  const primaryTopic = nameOf(data.topics[0]) || 'Kafka source';
  const primaryTable = nameOf(data.tables[0]) || 'Cassandra sink';

  return (
    <section className={`panel environment-panel featured-environment ${compact ? 'compact-environment' : ''}`}>
      <div className="environment-hero">
        <div>
          <span className="eyebrow">Data context</span>
          <h2>Available Data Environment</h2>
          {!compact && <p>Use these live backend resources when describing the pipeline you want to generate.</p>}
        </div>
        <div className="environment-actions">
          <button type="button" onClick={onRefresh} disabled={loading}>
            <RefreshCw size={14} className={loading ? 'spin-icon' : ''} />
            Refresh
          </button>
          <button type="button" className="collapse-button" onClick={() => setOpen((value) => !value)}>
            <ChevronDown size={16} className={open ? 'open' : ''} />
            {open ? 'Collapse' : 'Expand'}
          </button>
        </div>
      </div>

      <div className="environment-stat-grid" aria-label="Environment summary">
        <article>
          <span><Zap size={15} /> Kafka</span>
          <strong>{loading ? '-' : error ? 'Unavailable' : primaryTopic}</strong>
          <small>{data.topics.length ? `${data.topics.length} topic(s) available` : 'No topic metadata'}</small>
        </article>
        <article>
          <span><Server size={15} /> Spark</span>
          <strong>{sparkLabel}</strong>
          <small>{masterLabel}</small>
        </article>
        <article>
          <span><Database size={15} /> Cassandra</span>
          <strong>{loading ? '-' : error ? 'Unavailable' : primaryTable}</strong>
          <small>{data.tables.length ? `${data.tables.length} writable table(s)` : 'No table metadata'}</small>
        </article>
        <article>
          <span><Table2 size={15} /> Schema</span>
          <strong>{data.fields.length || '-'}</strong>
          <small>available field(s)</small>
        </article>
      </div>

      {open && (
        <div className="environment-body">
          {error && <div className="inline-error">{error}</div>}
          {loading && <div className="inline-muted">Loading environment metadata...</div>}

          {!loading && !error && (
            <div className="environment-content-grid">
              <div className="resource-stack">
                <article className="resource-card">
                  <h3><Zap size={16} /> Kafka Sources</h3>
                  {data.topics.length ? (
                    <ul>
                      {data.topics.map((topic) => (
                        <li key={nameOf(topic)}>
                          <strong>{nameOf(topic)}</strong>
                          {topic.description && <span>{topic.description}</span>}
                        </li>
                      ))}
                    </ul>
                  ) : <p>No Kafka topic metadata returned.</p>}
                </article>

                <article className="resource-card">
                  <h3><Database size={16} /> Cassandra Sinks</h3>
                  {data.tables.length ? (
                    <ul>
                      {data.tables.map((table) => (
                        <li key={nameOf(table)}>
                          <strong>{nameOf(table)}</strong>
                          {table.description && <span>{table.description}</span>}
                        </li>
                      ))}
                    </ul>
                  ) : <p>No Cassandra table metadata returned.</p>}
                </article>
              </div>

              <div className="resource-stack">
                <article className="resource-card compact-resource">
                  <h3><Server size={16} /> Spark Runtime</h3>
                  {data.spark ? (
                    <dl>
                      {data.spark.master && <div><dt>Master</dt><dd>{data.spark.master}</dd></div>}
                      {data.spark.supported_api && <div><dt>API</dt><dd>{data.spark.supported_api}</dd></div>}
                      {data.spark.default_streaming_trigger && <div><dt>Trigger</dt><dd>{data.spark.default_streaming_trigger}</dd></div>}
                    </dl>
                  ) : <p>No Spark metadata returned.</p>}
                </article>

                <article className="resource-card schema-resource">
                  <h3><Table2 size={16} /> GDELT Schema Fields</h3>
                  {data.fields.length ? (
                    <div className="field-list prominent-fields">
                      {data.fields.slice(0, 18).map((field) => (
                        <code key={field.name || field.field}>{field.name || field.field}</code>
                      ))}
                    </div>
                  ) : <p>No schema fields returned.</p>}
                </article>

                {data.tasks.length > 0 && (
                  <article className="resource-card tasks-resource">
                    <h3><Layers3 size={16} /> Supported Pipeline Tasks</h3>
                    <ul>
                      {data.tasks.slice(0, 4).map((task) => (
                        <li key={task}>
                          <span>{task}</span>
                        </li>
                      ))}
                    </ul>
                  </article>
                )}
              </div>
            </div>
          )}
        </div>
      )}
    </section>
  );
}
