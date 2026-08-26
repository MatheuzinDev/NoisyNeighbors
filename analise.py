"""Fase 4 - Analise da telemetria.

Uso:  python analise.py [run_id|--todas]
Sem argumento, analisa apenas a rodada mais recente do CSV.
"""
import sys

import pandas as pd

import config

df = pd.read_csv(config.CSV_PATH)
if df.empty:
    raise SystemExit(f"{config.CSV_PATH} esta vazio - rode o consumidor e o publisher antes.")
if "run_id" not in df.columns:
    df["run_id"] = "(sem run_id)"

arg = sys.argv[1] if len(sys.argv) > 1 else None
rodadas = sorted(df["run_id"].unique())
if arg == "--todas":
    pass
elif arg:
    df = df[df["run_id"] == arg]
    if df.empty:
        raise SystemExit(f"run_id '{arg}' nao encontrado. Disponiveis: {', '.join(rodadas)}")
elif len(rodadas) > 1:
    escolhida = rodadas[-1]
    print(f"AVISO: o CSV tem {len(rodadas)} rodadas ({', '.join(rodadas)}).")
    print(f"       Analisando so a mais recente: {escolhida}")
    print(f"       Use --todas ou um run_id para escolher outra.\n")
    df = df[df["run_id"] == escolhida]

df = df.sort_values("ack_time")
df["latencia"] = df["ack_time"] - df["publish_time"]
df["transito"] = df["receive_time"] - df["publish_time"]

janela_pub = df["publish_time"].max() - df["publish_time"].min()
janela_ack = df["ack_time"].max() - df["ack_time"].min()
vazao = len(df) / janela_ack if janela_ack > 0 else float("nan")

print(f"{len(df)} mensagens | publicacao {janela_pub:.0f}s | consumo {janela_ack:.0f}s "
      f"| vazao {vazao:.1f} msg/s")

# --- Sanidade: a fila entrou em colapso? --------------------------------
# Se o consumo demorar muito mais que a publicacao, todo tenant espera o
# backlog inteiro e a diferenca entre tenants desaparece. O teste deixa de
# medir noisy neighbor e passa a medir "quando o operador apertou enter".
colapso = janela_ack > 3 * janela_pub
if colapso:
    print(f"\n!! FILA EM COLAPSO: consumo ({janela_ack:.0f}s) >> publicacao ({janela_pub:.0f}s).")
    print(f"   As latencias abaixo medem espera em backlog, nao contencao entre tenants.")
    print(f"   Reduza a carga ou aumente a capacidade ate consumo ~ publicacao.")

def bloco(titulo, coluna):
    print(f"\n{titulo}")
    print(f"  {'tenant':20s} {'n':>6s} {'P50':>8s} {'P95':>8s} {'P99':>8s} {'max':>8s}")
    for tenant, g in df.groupby("tenant_id"):
        q = g[coluna].quantile([0.50, 0.95, 0.99])
        print(f"  {tenant:20s} {len(g):6d} {q[0.50]:8.3f} {q[0.95]:8.3f} "
              f"{q[0.99]:8.3f} {g[coluna].max():8.3f}")

bloco("LATENCIA PONTA A PONTA (publish -> ack), em segundos", "latencia")
bloco("LATENCIA DE TRANSITO (publish -> receive), em segundos", "transito")

print("\nINANICAO (intervalo entre acks consecutivos do mesmo tenant), em segundos")
print(f"  {'tenant':20s} {'P50':>8s} {'P99':>8s} {'maior':>8s} {'vazao':>10s}")
gaps_por_tenant = {}
for tenant, g in df.groupby("tenant_id"):
    g = g.sort_values("ack_time")
    gaps = g["ack_time"].diff().dropna()
    gaps_por_tenant[tenant] = gaps
    jan = g["ack_time"].max() - g["ack_time"].min()
    vz = len(g) / jan if jan > 0 else float("nan")
    if gaps.empty:
        print(f"  {tenant:20s} {'-':>8s} {'-':>8s} {'-':>8s} {vz:7.1f}/s")
    else:
        print(f"  {tenant:20s} {gaps.quantile(.5):8.3f} {gaps.quantile(.99):8.3f} "
              f"{gaps.max():8.3f} {vz:7.1f}/s")

# --- Criterio de decisao -------------------------------------------------
grandes = [t for t in df["tenant_id"].unique() if "grande" in t]
pequenos = [t for t in df["tenant_id"].unique() if "pequeno" in t]
if not (grandes and pequenos):
    sys.exit(0)

lat_g = df[df["tenant_id"].isin(grandes)]["latencia"]
lat_p = df[df["tenant_id"].isin(pequenos)]["latencia"]
gap_g = pd.concat([gaps_por_tenant[t] for t in grandes])
gap_p = pd.concat([gaps_por_tenant[t] for t in pequenos])

razao_lat = lat_p.quantile(.99) / lat_g.quantile(.99)
razao_gap = gap_p.quantile(.99) / gap_g.quantile(.99)

print("\nCRITERIO DE DECISAO")
print(f"  latencia P99   pequeno {lat_p.quantile(.99):8.3f}s  vs grande {lat_g.quantile(.99):8.3f}s"
      f"   -> {razao_lat:.1f}x")
print(f"  gap P99        pequeno {gap_p.quantile(.99):8.3f}s  vs grande {gap_g.quantile(.99):8.3f}s"
      f"   -> {razao_gap:.1f}x")

if colapso:
    print("\n  VEREDITO INVALIDO: com a fila em colapso os tenants convergem para a mesma")
    print("  espera e a comparacao nao significa nada. Ajuste a carga e repita.")
elif razao_gap >= 5 or razao_lat >= 2:
    print("\n  NOISY NEIGHBOR VISIVEL: o tenant pequeno e' penalizado pelo grande na mesma")
    print("  subscription. Os parametros servem de base para o benchmark completo.")
else:
    print("\n  EFEITO FRACO: suba a taxa do tenant grande, aumente TRABALHO_SINTETICO")
    print("  ou estenda a duracao ate a utilizacao passar de 100%.")
