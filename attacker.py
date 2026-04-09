import sys
import time
import random
import string
import requests
import json
from datetime import datetime
from kafka import KafkaProducer
from nft_models import Bloco, TransacaoNFT
import os


# ============================================================================
# CONFIG
# ============================================================================
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
REDE_CENTRAL_URL = os.environ.get('REDE_CENTRAL_URL', 'http://localhost:5000')
INTERVALO_POLL = 2  # segundos

meu_id = sys.argv[1] if len(sys.argv) > 1 else 'Minerador'
kafka_producer = None


# ============================================================================
# KAFKA
# ============================================================================
def conectar_kafka():
    """Inicializa Kafka producer"""
    global kafka_producer
    max_tentativas = 10
    
    for tentativa in range(max_tentativas):
        try:
            kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                acks='all',
                retries=3
            )
            print(f"[OK] Kafka conectado")
            return
        except:
            print(f"[TENTANDO] Kafka ({tentativa + 1}/{max_tentativas})...")
            time.sleep(2)
    
    print("[AVISO] Kafka offline, mas continuando")


def publicar(topico: str, evento: dict):
    """Publica no Kafka"""
    if not kafka_producer:
        return
    try:
        kafka_producer.send(topico, value=evento)
    except:
        pass


# ============================================================================
# HTTP API
# ============================================================================
def conectar_rede(url: str):
    """Aguarda conexão com rede central"""
    max_tentativas = 60
    
    for tentativa in range(max_tentativas):
        try:
            resp = requests.get(f'{url}/minerador/status', timeout=5)
            if resp.status_code == 200:
                print(f"[OK] Rede Central conectada!")
                return True
        except:
            pass
        
        print(f"[TENTANDO] Aguardando Rede Central ({tentativa + 1}/{max_tentativas})...")
        time.sleep(3)
    
    print("[ERRO] Não foi possível conectar à Rede Central")
    sys.exit(1)


def obter_status():
    """Pega status da rede"""
    try:
        resp = requests.get(f'{REDE_CENTRAL_URL}/minerador/status', timeout=5)
        return resp.json()
    except:
        return None


def submeter_bloco(bloco_dict: dict):
    """Submete bloco à rede central"""
    try:
        resp = requests.post(
            f'{REDE_CENTRAL_URL}/bloco',
            json=bloco_dict,
            timeout=5
        )
        return resp.json()
    except Exception as e:
        return {'aceito': False, 'mensagem': str(e)}


# ============================================================================
# PROOF OF WORK
# ============================================================================
def redo_proof_of_work(blocos: list, dificuldade: int):
    if len(blocos) < 2:
        return None

    penultimo_bloco = blocos[-2]
    ultimo_bloco_dados = blocos[-1]
    
    # --- CONVERSÃO DE TRANSAÇÕES (O PONTO CRÍTICO) ---
    transacoes_obj_list = []
    for tx in ultimo_bloco_dados['transacoes']:
        # Criamos objetos Reais de TransacaoNFT a partir dos dicionários do JSON
        nova_tx = TransacaoNFT(
            tipo=tx.get('tipo'),
            origem=tx.get('origem'),
            destino=tx.get('destino'),
            nft_id=tx.get('nft_id'),
            metadados=tx.get('metadados')
        )
        transacoes_obj_list.append(nova_tx)
    
    # Aplicamos a alteração didática na última transação da lista de objetos
    transacoes_obj_list[-1].destino = 'attacker'
    
    print(f"[*] Alterando destino da NFT {transacoes_obj_list[-1].nft_id} para 'attacker'")

    # --- CRIAÇÃO DO OBJETO BLOCO ---
    novo_bloco_obj = Bloco(
        index=ultimo_bloco_dados['index']+1,
        transacoes=transacoes_obj_list, # Agora é uma lista de OBJETOS
        previous_hash=penultimo_bloco['hash'],
        minerador='attacker_miner'
    )

    print(f"[*] Minerando bloco #{novo_bloco_obj.index}...")
    
    nonce = 0
    while True:
        hash_gerado = novo_bloco_obj.calcular_hash(nonce)
        
        if hash_gerado.startswith('0' * dificuldade):
            novo_bloco_obj.hash = hash_gerado
            novo_bloco_obj.nonce = nonce
            return novo_bloco_obj 
        
        nonce += 1
        if nonce % 1000000 == 0:
            print(f"   [POW] Tentativas: {nonce}...")


# ============================================================================
# MINERADOR PRINCIPAL
# ============================================================================
def minerador_principal():
    """Loop de mineração"""
    print(f"\n{'='*70}")
    print(f"Attacker [{meu_id}] iniciado")
    print(f"{'='*70}\n")
    
    ultima_altura = 0
    
    while True:
        try:
            status = obter_status()
            if not status:
                print("[AVISO] Rede offline")
                time.sleep(INTERVALO_POLL)
                continue
            
            altura = status['altura']
            dificuldade = status['dificuldade']
            mempool = status['mempool']

            resp = requests.get(f'{REDE_CENTRAL_URL}/explorer', timeout=5)
            while resp.status_code != 200:
                time_sleep(INTERVALO_POLL)
                resp = requests.get(f'{REDE_CENTRAL_URL}/explorer', timeout=5)

            data = resp.json()
            blocos_existentes = data['blocos']
            
            # Chama a função e recebe o objeto Bloco já minerado
            bloco_fraudulento = redo_proof_of_work(blocos_existentes, dificuldade)

            if bloco_fraudulento:
                print(f"\n[SUBMETENDO] Bloco substituto à rede...")
                # bloco_fraudulento já é uma instância da classe Bloco
                #print(f"DEBUG: Tipo do bloco_fraudulento é {type(bloco_fraudulento)}")
                resultado = submeter_bloco(bloco_fraudulento.para_dict())
                
                if resultado.get('aceito'):
                    print(f"\033[92m[SUCESSO]\033[0m Bloco aceito pela rede central!")
                else:
                    print(f"\033[91m[FALHA]\033[0m Rede rejeitou o bloco. Motivo: {resultado.get('mensagem')}")
                    
                    time.sleep(1)
                
        except KeyboardInterrupt:
                print("\n\n[PARADO] Attacker encerrado")
                break
        except Exception as e:
                print(f"[ERRO] {e}")
                time.sleep(INTERVALO_POLL)


# ============================================================================
# MAIN
# ============================================================================
if __name__ == '__main__':
    conectar_kafka()
    conectar_rede(REDE_CENTRAL_URL)
    minerador_principal()
