#!/bin/bash
set -e

echo "==> Downloading fine-tuned GGUF from HuggingFace Hub..."
mkdir -p /models

if [ -n "$HF_TOKEN" ]; then
    huggingface-cli download "$HF_MODEL_REPO" nl2pipeline-qwen35-4b-q4_k_m.gguf \
        --local-dir /models/ \
        --token "$HF_TOKEN"
else
    huggingface-cli download "$HF_MODEL_REPO" nl2pipeline-qwen35-4b-q4_k_m.gguf \
        --local-dir /models/
fi

echo "==> Registering fine-tuned model with Ollama..."
ollama serve &
OLLAMA_PID=$!

# Wait for Ollama API to be ready
until curl -sf http://localhost:11434/api/tags > /dev/null 2>&1; do
    echo "   waiting for Ollama..."
    sleep 2
done

ollama create nl2pipeline-ft -f /app/Modelfile
echo "==> Model registered successfully."

kill $OLLAMA_PID
wait $OLLAMA_PID 2>/dev/null || true

echo "==> Starting services via supervisord..."
exec supervisord -c /etc/supervisor/conf.d/nl2pipeline.conf
