# Fase 2 Publisher (gerador de carga)

# from google.cloud import pubsub_v1
# import time, json, threading

# publisher = pubsub_v1.PublisherClient()
# topic_path = publisher.topic_path("tcc-pubsub-piloto", "pedidos-integracao")

# def publicar(tenant_id, taxa_por_segundo, duracao_segundos):
#     intervalo = 1.0 / taxa_por_segundo
#     fim = time.time() + duracao_segundos
#     while time.time() < fim:
#         payload = {
#             "tenant_id": tenant_id,
#             "publish_time_client": time.time()
#         }
#         publisher.publish(topic_path, json.dumps(payload).encode("utf-8"))
#         time.sleep(intervalo)

# threads = [
#     threading.Thread(target=publicar, args=("tenant_grande", 100, 60)),
#     threading.Thread(target=publicar, args=("tenant_pequeno_1", 1, 60)),
#     threading.Thread(target=publicar, args=("tenant_pequeno_2", 1, 60)),
# ]
# for t in threads: t.start()
# for t in threads: t.join()


# Fase 3 — Consumidor com telemetria embutida

# from google.cloud import pubsub_v1
# import json, time, csv

# subscriber = pubsub_v1.SubscriberClient()
# sub_path = subscriber.subscription_path("tcc-pubsub-piloto", "sub-baseline")

# arquivo = open("telemetria.csv", "a", newline="")
# writer = csv.writer(arquivo)

# def callback(message):
#     dados = json.loads(message.data.decode("utf-8"))
#     receive_time = time.time()
#     # trabalho sintético mínimo
#     time.sleep(0.01)
#     ack_time = time.time()

#     writer.writerow([
#         dados["tenant_id"],
#         dados["publish_time_client"],
#         receive_time,
#         ack_time
#     ])
#     arquivo.flush()
#     message.ack()

# streaming_pull = subscriber.subscribe(sub_path, callback=callback)
# print("Consumindo...")
# try:
#     streaming_pull.result()
# except KeyboardInterrupt:
#     streaming_pull.cancel()


# Execução

# O que fazer: rodar consumidor e publisher em paralelo, deixar terminar, conferir se o CSV foi populado.

# Como: dois terminais — um com o consumidor rodando primeiro (esperando mensagens), outro disparando o publisher depois. Deixar rodar até o publisher terminar e o backlog esvaziar.


# Análise mínima

# import pandas as pd

# df = pd.read_csv("telemetria.csv", names=["tenant_id", "publish_time", "receive_time", "ack_time"])
# df["latencia"] = df["ack_time"] - df["publish_time"]

# print(df.groupby("tenant_id")["latencia"].quantile([0.5, 0.99]))

# # tempo de inanição: maior gap entre acks consecutivos do mesmo tenant
# for tenant, grupo in df.groupby("tenant_id"):
#     grupo = grupo.sort_values("ack_time")
#     gaps = grupo["ack_time"].diff().dropna()
#     print(tenant, "maior gap:", gaps.max() if not gaps.empty else 0)

# Critério de decisão

# O que verificar: se a latência P99 do tenant_pequeno for visivelmente maior que a do tenant_grande, e/ou se o tempo de inanição do pequeno for perceptível (segundos, não milissegundos), o efeito de noisy neighbor apareceu — os parâmetros servem de base para o benchmark completo. Se os números ficarem parecidos entre tenants, a taxa do tenant grande provavelmente precisa subir, ou a duração do teste precisa aumentar, antes de levar isso ao professor.