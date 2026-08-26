"""Configuracao compartilhada pelo publisher, consumidor e analise."""

# ATENCAO: use o PROJECT_ID (identificador unico), nao o nome de exibicao
# do Console. Descubra com:  gcloud projects list
PROJECT_ID = "project-74596b27-46c9-4ed1-b91"

TOPIC_ID = "pedidos-integracao"
SUB_ID = "sub-baseline"

CSV_PATH = "telemetria.csv"
COLUNAS = ["run_id", "tenant_id", "publish_time", "receive_time", "ack_time"]

# Perfil de carga: (tenant_id, mensagens por segundo, duracao em segundos)
CARGA = [
    ("tenant_grande", 100, 60),
    ("tenant_pequeno_1", 1, 60),
    ("tenant_pequeno_2", 1, 60),
]

# Trabalho sintetico por mensagem, em segundos. Com NUM_WORKERS threads,
# a vazao maxima do consumidor e' NUM_WORKERS / TRABALHO_SINTETICO msg/s.
TRABALHO_SINTETICO = 0.01
NUM_WORKERS = 1

# Buffer de pre-busca do consumidor. NAO faz parte do experimento: existe so
# para o cliente nao ficar serializado no RTT de rede. Mantenha folgado.
PREFETCH = 200

# Identifica a rodada no payload, para a analise nao misturar execucoes.
import datetime as _dt
RUN_ID = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
