import { Check, Copy, Download, FileCode2 } from 'lucide-react';
import { useMemo, useState } from 'react';

function tokenise(line) {
  const escaped = line
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');

  return escaped
    .replace(/(".*?"|'.*?')/g, '<span class="tok-string">$1</span>')
    .replace(/\b(from|import|as|class|def|return|if|elif|else|for|while|in|with|try|except|finally|True|False|None|and|or|not|lambda)\b/g, '<span class="tok-keyword">$1</span>')
    .replace(/\b(SparkSession|StructType|StructField|StringType|DoubleType|IntegerType|BooleanType|TimestampType|DataFrame)\b/g, '<span class="tok-type">$1</span>')
    .replace(/\b(\d+(?:\.\d+)?)\b/g, '<span class="tok-number">$1</span>')
    .replace(/(#.*)$/g, '<span class="tok-comment">$1</span>');
}

export default function CodeViewer({ code, onCopy, onDownload }) {
  const [copied, setCopied] = useState(false);
  const lines = useMemo(() => (code ? code.split('\n') : []), [code]);

  const copyCode = async () => {
    if (!code) return;
    await navigator.clipboard?.writeText(code);
    setCopied(true);
    onCopy?.();
    window.setTimeout(() => setCopied(false), 1400);
  };

  return (
    <section className="panel code-panel">
      <div className="code-heading">
        <div>
          <h2>Generated Pipeline</h2>
          <p>Final Python pipeline returned by the backend.</p>
        </div>
        <div className="code-actions">
          <button type="button" onClick={copyCode} disabled={!code}>
            {copied ? <Check size={15} /> : <Copy size={15} />}
            Copy Code
          </button>
          <button type="button" onClick={onDownload} disabled={!code}>
            <Download size={15} />
            Download .py
          </button>
        </div>
      </div>

      <div className="code-frame" aria-label="Generated Python pipeline">
        <div className="file-bar">
          <FileCode2 size={15} />
          <span>generated_pipeline.py</span>
          <strong>Python</strong>
        </div>
        {code ? (
          <div className="code-lines">
            {lines.map((line, index) => (
              <div className="code-line" key={`${index}-${line}`}>
                <span className="line-number">{index + 1}</span>
                <span className="line-content" dangerouslySetInnerHTML={{ __html: tokenise(line || ' ') }} />
              </div>
            ))}
          </div>
        ) : (
          <div className="code-empty">
            <FileCode2 size={28} />
            <strong>No generated code yet</strong>
            <p>Submit a pipeline request to view the generated Python file here.</p>
          </div>
        )}
      </div>
    </section>
  );
}
