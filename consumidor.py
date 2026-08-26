"""Fase 3 - Consumidor com telemetria embutida.

Grava uma linha por mensagem em telemetria.csv:
    tenant_id, publish_time, receive_time, ack_time

Para sozinho apos IDLE_TIMEOUT segundos sem receber nada (backlog vazio),
ou com Ctrl+C.
"""
import csv, json, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.subscriber.scheduler import ThreadScheduler

import config

IDLE_TIMEOUT = 15.0   # segundos sem mensagem antes de encerrar sozinho

subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(config.PROJECT_ID, config.SUB_ID)

arquivo = open(config.CSV_PATH, "w", newline="")
writer = csv.writer(arquivo)
writer.writerow(config.COLUNAS)

# O streaming pull entrega mensagens em varias threads: csv.writer nao e'
# thread-safe, entao toda escrita passa por este lock.
lock = threading.Lock()
total = 0
ultimo_evento = time.time()

def callback(message):
    global total, ultimo_evento
    receive_time = time.time()
    try:
        dados = json.loads(message.data.decode("utf-8"))
        tenant_id = dados["tenant_id"]
        publish_time = dados["publish_time_client"]
        run_id = dados.get("run_id", "?")
    except (ValueError, KeyError):
        message.ack()   # descarta mensagem fora do formato (ex: smoke test)
        return

    time.sleep(config.TRABALHO_SINTETICO)   # trabalho sintetico minimo
    ack_time = time.time()

    with lock:
        writer.writerow([run_id, tenant_id, publish_time, receive_time, ack_time])
        arquivo.flush()
        total += 1
        ultimo_evento = ack_time
        n = total

    message.ack()
    if n % 500 == 0:
        print(f"  {n} mensagens processadas...", flush=True)

scheduler = ThreadScheduler(ThreadPoolExecutor(max_workers=config.NUM_WORKERS))
# NUM_WORKERS controla a CONCORRENCIA (a topologia A em si).
# max_messages e' so o buffer de pre-busca do cliente: se ficar pequeno,
# o consumidor vira refem do RTT de rede e a vazao despenca por um motivo
# que nao tem nada a ver com o experimento.
flow_control = pubsub_v1.types.FlowControl(max_messages=config.PREFETCH)

streaming_pull = subscriber.subscribe(
    sub_path, callback=callback, scheduler=scheduler, flow_control=flow_control
)

teto = config.NUM_WORKERS / config.TRABALHO_SINTETICO
oferecida = sum(taxa for _, taxa, _ in config.CARGA)

print(f"Consumindo {sub_path}")
print(f"  {config.NUM_WORKERS} worker(s) x {config.TRABALHO_SINTETICO*1000:.0f}ms por mensagem"
      f" -> teto de {teto:.0f} msg/s")
print(f"  carga oferecida pelo publisher: {oferecida} msg/s"
      f"  (utilizacao {oferecida/teto*100:.0f}%)")
if teto > oferecida * 1.5:
    print(f"  AVISO: capacidade folgada demais - sem fila nao ha noisy neighbor.")
    print(f"         reduza NUM_WORKERS, aumente TRABALHO_SINTETICO ou suba a taxa em config.CARGA.")
print(f"  encerra sozinho apos {IDLE_TIMEOUT:.0f}s sem mensagens (ou Ctrl+C)\n")

inicio = time.time()
try:
    while True:
        time.sleep(1)
        if not streaming_pull.running():
            erro = streaming_pull.exception(timeout=0)
            raise SystemExit(f"\nERRO na assinatura {sub_path}\n  "
                             f"{type(erro).__name__}: {erro}")
        with lock:
            ocioso = time.time() - ultimo_evento
            visto = total
        if visto > 0 and ocioso > IDLE_TIMEOUT:
            print(f"\n{IDLE_TIMEOUT:.0f}s sem mensagens - backlog vazio.")
            break
except KeyboardInterrupt:
    print("\nInterrompido.")
finally:
    streaming_pull.cancel()
    try:
        streaming_pull.result(timeout=30)
    except Exception:
        pass
    arquivo.close()

duracao = time.time() - inicio
print(f"{total} mensagens em {duracao:.1f}s -> {config.CSV_PATH}")
if total == 0:
    print("Nenhuma mensagem recebida. O publisher chegou a rodar?", file=sys.stderr)
