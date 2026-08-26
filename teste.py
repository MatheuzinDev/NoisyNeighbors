"""Fase 2 - Publisher (gerador de carga).

Publica em paralelo, um thread por tenant, conforme config.CARGA.
"""
import json, threading, time

from google.cloud import pubsub_v1

import config

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(config.PROJECT_ID, config.TOPIC_ID)

resultados = {}
lock = threading.Lock()

def publicar(tenant_id, taxa_por_segundo, duracao_segundos):
    intervalo = 1.0 / taxa_por_segundo
    fim = time.time() + duracao_segundos
    futures = []
    while time.time() < fim:
        payload = {
            "run_id": config.RUN_ID,
            "tenant_id": tenant_id,
            "publish_time_client": time.time()
        }
        futures.append(publisher.publish(topic_path, json.dumps(payload).encode("utf-8")))
        time.sleep(intervalo)

    ok, erros = 0, []
    for f in futures:
        try:
            f.result(timeout=30)
            ok += 1
        except Exception as e:
            erros.append(e)
    with lock:
        resultados[tenant_id] = (ok, erros)

# Teste de fumaca: falha em 2s em vez de 60 se projeto/topico/permissao
# estiverem errados.
try:
    publisher.publish(topic_path, b'{"smoke": true}').result(timeout=30)
except Exception as e:
    raise SystemExit(f"ERRO ao publicar em {topic_path}\n  {type(e).__name__}: {e}")

print(f"Publicando em {topic_path}  (run_id={config.RUN_ID})")
for tenant, taxa, duracao in config.CARGA:
    print(f"  {tenant:20s} {taxa:4d} msg/s x {duracao}s = {taxa*duracao} mensagens")
print()

inicio = time.time()
threads = [threading.Thread(target=publicar, args=c) for c in config.CARGA]
for t in threads: t.start()
for t in threads: t.join()

print(f"Concluido em {time.time() - inicio:.1f}s")
total_ok = total_err = 0
for tenant, (ok, erros) in sorted(resultados.items()):
    total_ok += ok
    total_err += len(erros)
    linha = f"  {tenant:20s} {ok:6d} ok"
    if erros:
        linha += f"  {len(erros):6d} FALHAS  (ex: {type(erros[0]).__name__}: {str(erros[0])[:80]})"
    print(linha)
print(f"  {'TOTAL':20s} {total_ok:6d} ok  {total_err:6d} falhas")
