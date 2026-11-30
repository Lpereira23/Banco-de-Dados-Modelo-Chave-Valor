# Distributed Key-Value Database

Um banco de dados distribuído simples, baseado no modelo chave-valor, desenvolvido com Python e gRPC.

Cada Node armazena os dados localmente em arquivos JSON, replica as operações de escrita para os peers e utiliza Relógios Lógicos de Lamport para ordenar as atualizações.

## Funcionalidades

- Operações `PUT`, `GET` e `DELETE`.
- Replicação entre múltiplos Nodes por meio de gRPC.
- Relógios Lógicos de Lamport.
- Resolução de conflitos utilizando a estratégia Last-Write-Wins (LWW).
- Persistência local baseada em arquivos JSON.
- Tratamento básico de peers indisponíveis.
- Fila persistente para novas tentativas de replicações malsucedidas.
- Sincronização explícita de estado entre Nodes.

## Requisitos

- Python 3.10+
- `grpcio`
- `grpcio-tools`

## Configuração

Crie e ative um ambiente virtual:

```bash
python -m venv .venv
source .venv/bin/activate
```

Instale as dependências dentro do ambiente virtual:

```bash
pip install -r requirements.txt
```

Gere os arquivos Python do gRPC (esta etapa não é necessária caso você tenha baixado o repositório já contendo os arquivos `database_pb2.py` e `database_pb2_grpc.py`):

```bash
python -m grpc_tools.protoc \
  -I proto \
  --python_out=. \
  --grpc_python_out=. \
  proto/database.proto
```

Essa operação irá gerar:

```txt
database_pb2.py
database_pb2_grpc.py
```

## Execução dos Nodes

Inicie o Node 1:

```bash
python node.py --id node1 --port 50051 --peers localhost:50052
```

Inicie o Node 2 em outro terminal:

```bash
python node.py --id node2 --port 50052 --peers localhost:50051
```

Cada Node armazena seus dados locais em:

```txt
data/<node_id>.json
```

## Utilização do Client

Verifique a disponibilidade de um Node por meio de um Ping:

```bash
python client.py --node adress ping
```

Insira um valor:

```bash
python client.py put key value
```

Exclua um valor:

```bash
python client.py delete key
```

Sincronize um Node a partir de outro:

```bash
python client.py --node localhost:50052 sync-from localhost:50051
```

Neste exemplo, o `node2` solicita ao `node1` seu estado completo e mescla os itens recebidos, utilizando as mesmas regras de comparação de Relógios de Lamport e de conflito por `node_id` aplicadas durante o processo de replicação convencional.

## Teste de Recuperação de Falhas

O projeto agora armazena as replicações malsucedidas e realiza novas tentativas de envio automaticamente.

Inicie somente o Node 1:

```bash
python node.py --id node1 --port 50051 --peers localhost:50052
```

Grave um valor enquanto o Node 2 estiver offline:

```bash
python client.py --node localhost:50051 put offline-test value1
```

O Node 1 aplicará a operação de escrita localmente e armazenará a replicação malsucedida para uma nova tentativa de envio.

Em seguida, inicie o Node 2 em outro terminal:

```bash
python node.py --id node2 --port 50052 --peers localhost:50051
```

Após alguns segundos, o Node 1 deverá entregar a replicação pendente. Confirme o recebimento diretamente no Node 2:

```bash
python client.py --node localhost:50052 get offline-test
```

As replicações pendentes são armazenadas em:

```txt
data/<node_id>_pending_replications.json
```

## Teste de Sincronização Explícita

Inicie dois Nodes sem configurar um como peer do outro:

```bash
python node.py --id node1 --port 50051
python node.py --id node2 --port 50052
```

Grave um valor somente no Node 1:

```bash
python client.py --node localhost:50051 put manual-sync value2
```

Neste momento, o Node 2 ainda não conhece essa chave. Confirme:

```bash
python client.py --node localhost:50052 get manual-sync
```

Agora, sincronize o Node 2 a partir do Node 1:

```bash
python client.py --node localhost:50052 sync-from localhost:50051
```

Confirme que o Node 2 recebeu o valor:

```bash
python client.py --node localhost:50052 get manual-sync
```

## Benchmark

Execute o script de benchmark a partir do diretório raiz do projeto:

```bash
python benchmark.py
```

O script inicia Nodes temporários, executa os principais cenários de teste, apresenta um resumo dos resultados e grava os dados em:

```txt
benchmark_results.csv
```

É possível alterar a quantidade de operações de escrita utilizadas nos testes de latência:

```bash
python benchmark.py --iterations 50
```

O benchmark contempla os seguintes cenários:

- `single_node_put`: latência de escrita utilizando apenas um Node.
- `replicated_put_two_nodes`: latência de escrita utilizando dois Nodes online.
- `offline_peer_recovery`: operação de escrita com uma réplica offline e medição do tempo de recuperação automática.
- `explicit_sync`: sincronização manual de estado entre dois Nodes.

## Observações

- Quase todos os comandos possuem um menu de ajuda, acessível por meio do parâmetro `-h`.
- A replicação ocorre somente quando uma operação de escrita é recebida.
- As replicações malsucedidas são submetidas automaticamente a novas tentativas enquanto o Node de origem estiver em execução.
- Um Node que permaneceu offline pode receber as atualizações perdidas quando o Node de origem realizar novas tentativas de entrega das replicações pendentes.
- Um Node também pode solicitar a sincronização explícita de outro Node.
- Atualizações concorrentes são resolvidas utilizando o Relógio de Lamport e, em caso de empate, o `node_id` é utilizado como critério de desempate.