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

function schemaFields(environment, schemaRef) {
  return asArray(environment?.[schemaRef]?.fields);
}

function labelForDataset(dataset) {
  return dataset?.display_name || dataset?.name || dataset?.id || 'Dataset';
}

function normaliseEnvironment(environment) {
  if (!environment) {
    return {
      datasets: [],
      topics: [],
      sourceTopics: [],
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
  const sourceTopics = topics.filter((topic) => topic?.type !== 'error' && !String(nameOf(topic)).includes('dlq'));

  const tables = asArray(environment.cassandra_tables).length
    ? asArray(environment.cassandra_tables).filter((table) => !String(nameOf(table)).includes('pipeline_runs'))
    : asArray(catalog.available_cassandra_tables);

  const gdeltFields = asArray(environment.gdelt_schema?.fields);
  const amazonFields = asArray(environment.amazon_schema?.fields);
  const configuredDatasets = asArray(environment.datasets);
  const datasets = configuredDatasets.length
    ? configuredDatasets.map((dataset) => ({
      ...dataset,
      label: labelForDataset(dataset),
      fields: schemaFields(environment, dataset.schema_ref),
      topic: dataset.source_topic,
    }))
    : [
      gdeltFields.length && {
        id: 'gdelt',
        label: 'GDELT news events',
        topic: 'gdelt-events-raw',
        description: 'Global news events with country, actor, tone, and event-code fields.',
        fields: gdeltFields,
      },
      amazonFields.length && {
        id: 'amazon',
        label: 'Amazon reviews',
        topic: 'amazon-reviews-raw',
        description: 'Product reviews with ratings, helpful votes, verification, and review text.',
        fields: amazonFields,
      },
    ].filter(Boolean);

  return {
    datasets,
    topics,
    sourceTopics,
    spark: environment.services?.spark || null,
    tables,
    fields: [...gdeltFields, ...amazonFields],
    tasks: asArray(catalog.supported_pipeline_tasks),
  };
}

export default function EnvironmentMetadata({ environment, loading, error, onRefresh, compact = false }) {
  const [open, setOpen] = useState(!compact);
  const data = useMemo(() => normaliseEnvironment(environment), [environment]);
  const sparkLabel = data.spark?.supported_api || data.spark?.language || 'Spark';
  const masterLabel = data.spark?.master || 'Configured by backend';
  const datasetLabel = data.datasets.length
    ? data.datasets.map((dataset) => dataset.label).join(' + ')
    : 'No datasets';
  const inputLabel = data.sourceTopics.length > 1
    ? `${data.sourceTopics.length} Kafka streams`
    : nameOf(data.sourceTopics[0]) || 'Kafka streams';
  const outputLabel = data.tables.length > 1
    ? `${data.tables.length} Cassandra tables`
    : nameOf(data.tables[0]) || 'Cassandra tables';
  const fieldCount = data.datasets.reduce((total, dataset) => total + dataset.fields.length, 0);

  return (
    <section className={`panel environment-panel featured-environment ${compact ? 'compact-environment' : ''}`}>
      <div className="environment-hero">
        <div>
          <span className="eyebrow">Data context</span>
          <h2>Data Available To Use</h2>
          {!compact && <p>Choose either news events or Amazon reviews, then describe the filter, aggregation, and Cassandra output you want.</p>}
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
          <span><Layers3 size={15} /> Datasets</span>
          <strong>{loading ? '-' : error ? 'Unavailable' : datasetLabel}</strong>
          <small>{fieldCount ? `${fieldCount} fields across ${data.datasets.length} dataset(s)` : 'No dataset metadata'}</small>
        </article>
        <article>
          <span><Zap size={15} /> Inputs</span>
          <strong>{loading ? '-' : error ? 'Unavailable' : inputLabel}</strong>
          <small>{data.sourceTopics.map(nameOf).join(', ') || 'No input topics'}</small>
        </article>
        <article>
          <span><Server size={15} /> Processing</span>
          <strong>{sparkLabel}</strong>
          <small>{masterLabel}</small>
        </article>
        <article>
          <span><Database size={15} /> Outputs</span>
          <strong>{loading ? '-' : error ? 'Unavailable' : outputLabel}</strong>
          <small>{data.tables.map(nameOf).join(', ') || 'No output tables'}</small>
        </article>
      </div>

      {open && (
        <div className="environment-body">
          {error && <div className="inline-error">{error}</div>}
          {loading && <div className="inline-muted">Loading environment metadata...</div>}

          {!loading && !error && (
            <div className="environment-content-grid">
              <div className="resource-stack">
                <article className="resource-card dataset-resource">
                  <h3><Layers3 size={16} /> Datasets</h3>
                  {data.datasets.length ? (
                    <ul className="dataset-list">
                      {data.datasets.map((dataset) => (
                        <li key={dataset.id || dataset.label}>
                          <div className="dataset-title">
                            <strong>{dataset.label}</strong>
                            {dataset.topic && <code>{dataset.topic}</code>}
                          </div>
                          {dataset.description && <span>{dataset.description}</span>}
                          <small>{dataset.fields.length} field(s) available</small>
                        </li>
                      ))}
                    </ul>
                  ) : <p>No dataset metadata returned.</p>}
                </article>

                <article className="resource-card">
                  <h3><Zap size={16} /> Live Inputs</h3>
                  {data.sourceTopics.length ? (
                    <ul>
                      {data.sourceTopics.map((topic) => (
                        <li key={nameOf(topic)}>
                          <strong>{nameOf(topic)}</strong>
                          {topic.description && <span>{topic.description}</span>}
                        </li>
                      ))}
                    </ul>
                  ) : <p>No Kafka source metadata returned.</p>}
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
                  <h3><Table2 size={16} /> Fields You Can Use</h3>
                  {data.datasets.length ? (
                    <div className="schema-group-list">
                      {data.datasets.map((dataset) => (
                        <div className="schema-group" key={`${dataset.id || dataset.label}-fields`}>
                          <strong>{dataset.label}</strong>
                          <div className="field-list prominent-fields">
                            {dataset.fields.slice(0, 18).map((field) => (
                              <code key={`${dataset.id || dataset.label}-${field.name || field.field}`}>
                                {field.name || field.field}
                              </code>
                            ))}
                          </div>
                        </div>
                      ))}
                    </div>
                  ) : <p>No schema fields returned.</p>}
                </article>

                <article className="resource-card">
                  <h3><Database size={16} /> Cassandra Outputs</h3>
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

                {data.tasks.length > 0 && (
                  <article className="resource-card tasks-resource">
                    <h3><Layers3 size={16} /> Things You Can Ask For</h3>
                    <ul>
                      {data.tasks.slice(0, 6).map((task) => (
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
