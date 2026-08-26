#!/usr/bin/env bash
# Roda um ciclo completo: limpa o backlog, sobe o consumidor, dispara o
# publisher uma unica vez, espera drenar e analisa.
#
#   ./rodar.sh              ciclo completo
#   ./rodar.sh --sem-purga  mantem o backlog atual da subscription
set -euo pipefail
cd "$(dirname "$0")"

# -u: sem -u o Python bufferiza stdout ao redirecionar para arquivo e as
# linhas de inicializacao do consumidor so aparecem no fim.
PY=".venv/bin/python -u"
LOG=consumidor.log
PURGAR=1
[[ "${1:-}" == "--sem-purga" ]] && PURGAR=0

[[ -x .venv/bin/python ]] || { echo "venv nao encontrada em $PY"; exit 1; }

eval "$($PY -c 'import config; print(f"PROJECT_ID={config.PROJECT_ID}\nSUB_ID={config.SUB_ID}\nRUN_ID={config.RUN_ID}")')"

echo "projeto=$PROJECT_ID  subscription=$SUB_ID"

# --- 1. descarta o backlog antigo ---------------------------------------
# Sem isso, mensagens de rodadas anteriores entram na medicao e a fila
# comeca cheia, o que mascara a contencao entre tenants.
if [[ $PURGAR -eq 1 ]]; then
  echo -n "purgando backlog... "
  if gcloud pubsub subscriptions seek "$SUB_ID" \
       --project="$PROJECT_ID" \
       --time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null 2>&1; then
    echo "ok"
  else
    echo "FALHOU"
    echo "  Rode 'gcloud auth login' (o CLI usa login separado do ADC)."
    echo "  Ou siga com --sem-purga, ciente de que o backlog antigo entra na medicao."
    exit 1
  fi
fi

# --- 2. consumidor em background ----------------------------------------
CONSUMIDOR_PID=""
encerrar() {
  if [[ -n "$CONSUMIDOR_PID" ]] && kill -0 "$CONSUMIDOR_PID" 2>/dev/null; then
    echo; echo "interrompendo consumidor (pid $CONSUMIDOR_PID)..."
    kill -INT "$CONSUMIDOR_PID" 2>/dev/null || true
    wait "$CONSUMIDOR_PID" 2>/dev/null || true
  fi
}
trap encerrar EXIT INT TERM

echo "subindo consumidor -> $LOG"
$PY consumidor.py >"$LOG" 2>&1 &
CONSUMIDOR_PID=$!

# Espera o consumidor estar de fato escutando. Disparar o publisher antes
# disso nao perde mensagem (a subscription retem), mas atrasa o inicio do
# consumo e infla a latencia das primeiras mensagens.
echo -n "aguardando consumidor ficar pronto"
for _ in $(seq 60); do
  if grep -q "encerra sozinho" "$LOG" 2>/dev/null; then echo " ok"; break; fi
  if ! kill -0 "$CONSUMIDOR_PID" 2>/dev/null; then
    echo " MORREU"; echo "---"; cat "$LOG"; exit 1
  fi
  echo -n "."; sleep 1
done
grep -q "encerra sozinho" "$LOG" || { echo " TIMEOUT"; cat "$LOG"; exit 1; }

grep -E "worker|carga oferecida|AVISO" "$LOG" | sed 's/^/  /'

# --- 3. publisher, uma vez so -------------------------------------------
echo
echo "=== publisher (run_id=$RUN_ID) ==="
$PY teste.py

# --- 4. espera drenar ---------------------------------------------------
echo
echo "=== drenando (consumidor encerra apos 15s sem mensagens) ==="
while kill -0 "$CONSUMIDOR_PID" 2>/dev/null; do
  ULTIMA=$(grep -oE '[0-9]+ mensagens processadas' "$LOG" | tail -1 || true)
  printf "\r  %-40s" "${ULTIMA:-aguardando...}"
  sleep 2
done
wait "$CONSUMIDOR_PID" 2>/dev/null || true
CONSUMIDOR_PID=""
echo
tail -n 3 "$LOG" | sed 's/^/  /'

# --- 5. analise ---------------------------------------------------------
echo
echo "=== analise ==="
$PY analise.py
